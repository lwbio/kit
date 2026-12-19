package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	lro "cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/uuid"
	v1 "github.com/lwbio/kit/control/v1"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	pending   = "PENDING"
	running   = "RUNNING"
	paused    = "PAUSED"
	retrying  = "RETRYING"
	succeeded = "SUCCEEDED"
	failed    = "FAILED"
	cancelled = "CANCELLED"
)

type job struct {
	Seq                          uint64 `gorm:"primaryKey;autoIncrement"`
	ID                           string `gorm:"size:36;uniqueIndex"`
	Owner                        string `gorm:"type:varbinary(128);index"`
	Kind                         string `gorm:"type:varbinary(128);index"`
	Dedupe                       string `gorm:"size:64;uniqueIndex"`
	Mutex                        string `gorm:"type:varbinary(200);index"`
	State                        string `gorm:"size:16;index"`
	Token, Traceparent, Failure  string
	Priority                     int
	Attempt                      uint32
	Input, Progress, Output      []byte    `gorm:"type:mediumblob"`
	Created, Updated, Due, Lease time.Time `gorm:"precision:6"`
}

func (job) TableName() string { return "kit_tasks" }

type entry struct {
	Seq           uint64 `gorm:"primaryKey;autoIncrement"`
	Job           string `gorm:"size:36;index"`
	State, Action string
	Attempt       uint32
	At            time.Time `gorm:"precision:6"`
}

func (entry) TableName() string { return "kit_task_history" }

type coordinator struct {
	ID uint64 `gorm:"primaryKey"`
}

func (coordinator) TableName() string { return "kit_task_coordinator" }

type Definition struct {
	Kind                      string
	Parallel, Priority        int
	Retries                   uint32
	Timeout                   time.Duration
	Input, Metadata, Response proto.Message
	Mutex                     func(owner string, input *anypb.Any) (string, error)
	Run                       func(context.Context, *Execution) (proto.Message, error)
}
type Tasks struct {
	v1.UnimplementedTaskServiceServer
	lro.UnimplementedOperationsServer
	db   *gorm.DB
	auth Authorize
	defs map[string]Definition
	ttl  time.Duration
}

func NewTasks(db *gorm.DB, auth Authorize, lease time.Duration, defs ...Definition) (*Tasks, error) {
	if db == nil || auth == nil || lease < time.Second || len(defs) == 0 {
		return nil, invalid
	}
	s := &Tasks{db: db, auth: auth, ttl: lease, defs: map[string]Definition{}}
	for _, d := range defs {
		if len(d.Kind) > 128 || strings.TrimSpace(d.Kind) == "" || d.Run == nil || d.Parallel < 1 || d.Timeout <= 0 || d.Priority < 0 || d.Priority > 100 || d.Response == nil || s.defs[d.Kind].Run != nil {
			return nil, invalid
		}
		s.defs[d.Kind] = d
	}
	return s, nil
}

func (s *Tasks) Migrate(ctx context.Context) error {
	db := s.db.WithContext(ctx)
	if e := db.AutoMigrate(&job{}, &entry{}, &coordinator{}); e != nil {
		return e
	}
	return db.Clauses(clause.OnConflict{DoNothing: true}).Create(&coordinator{1}).Error
}

func (s *Tasks) Register(g grpc.ServiceRegistrar, h *http.Server) {
	if g != nil {
		v1.RegisterTaskServiceServer(g, s)
		lro.RegisterOperationsServer(g, s)
	}
	if h != nil {
		v1.RegisterTaskServiceHTTPServer(h, s)
		s.registerOperations(h)
	}
}

func clock(db *gorm.DB) (time.Time, error) {
	var t time.Time
	err := db.Raw("SELECT UTC_TIMESTAMP(6)").Scan(&t).Error
	return t, err
}

func history(tx *gorm.DB, j *job, action string) error {
	return tx.Create(&entry{Job: j.ID, State: j.State, Attempt: j.Attempt, Action: action, At: j.Updated}).Error
}

func save(tx *gorm.DB, j *job, action string) error {
	if e := tx.Save(j).Error; e != nil {
		return e
	}
	return history(tx, j, action)
}

func unpack(b []byte) *anypb.Any {
	if len(b) == 0 {
		return nil
	}
	var a anypb.Any
	if proto.Unmarshal(b, &a) != nil {
		return nil
	}
	return &a
}

func (j *job) view() *v1.Task {
	t := &v1.Task{Id: j.ID, Kind: j.Kind, State: j.State, Attempt: j.Attempt, Operation: "operations/" + j.ID, Created: timestamppb.New(j.Created), Updated: timestamppb.New(j.Updated), Progress: unpack(j.Progress), FailureCode: j.Failure}
	if j.State == pending || j.State == retrying {
		t.Next = timestamppb.New(j.Due)
	}
	return t
}

func (s *Tasks) CreateTask(ctx context.Context, r *v1.CreateRequest) (*v1.Task, error) {
	owner, e := authorize(ctx, s.auth, v1.TaskService_CreateTask_FullMethodName)
	if e != nil {
		return nil, e
	}
	return s.enqueue(ctx, owner, r, "manual")
}

// Schedule shares idempotency across instances using the UTC scheduling window.
func (s *Tasks) Schedule(ctx context.Context, owner, kind string, at time.Time, interval time.Duration, input *anypb.Any) (*v1.Task, error) {
	if interval <= 0 || at.IsZero() {
		return nil, invalid
	}
	return s.enqueue(ctx, owner, &v1.CreateRequest{Kind: kind, RequestId: at.UTC().Truncate(interval).Format(time.RFC3339Nano), Input: input}, "scheduled")
}

func (s *Tasks) enqueue(ctx context.Context, owner string, r *v1.CreateRequest, origin string) (*v1.Task, error) {
	d, ok := s.defs[r.Kind]
	if !ok || owner == "" || len(owner) > 128 || r.RequestId == "" || len(r.RequestId) > 128 || (d.Input == nil) != (r.Input == nil) {
		return nil, invalid
	}
	var raw []byte
	if r.Input != nil {
		if len(r.Input.Value) > 1<<20 || !r.Input.MessageIs(d.Input) || r.Input.UnmarshalTo(d.Input.ProtoReflect().New().Interface()) != nil {
			return nil, invalid
		}
		raw, _ = proto.Marshal(r.Input)
	}
	mutex := ""
	if d.Mutex != nil {
		var e error
		mutex, e = d.Mutex(owner, r.Input)
		if e != nil || len(mutex) > 200 || mutex == "" {
			return nil, invalid
		}
	}
	h := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, h)
	dedupe := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%q/%q/%q/%q", owner, r.Kind, origin, r.RequestId))))
	var row job
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now, e := clock(tx)
		if e != nil {
			return e
		}
		j := job{ID: uuid.NewString(), Dedupe: dedupe, Owner: owner, Kind: r.Kind, State: pending, Input: raw, Created: now, Due: now, Updated: now, Lease: now, Priority: d.Priority, Mutex: mutex, Traceparent: h.Get("traceparent")}
		if e = tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&j).Error; e != nil {
			return e
		}
		if e = tx.Clauses(lock).Where("dedupe=?", dedupe).Take(&row).Error; e != nil {
			return e
		}
		if !bytes.Equal(raw, row.Input) {
			return conflict
		}
		if row.ID == j.ID {
			return history(tx, &j, origin)
		}
		return nil
	})
	if err != nil {
		return nil, safe(err)
	}
	return row.view(), nil
}

func (s *Tasks) find(ctx context.Context, owner, id string) (*job, error) {
	var j job
	if e := s.db.WithContext(ctx).Where("owner=? AND id=?", owner, id).Take(&j).Error; e != nil {
		return nil, safe(e)
	}
	return &j, nil
}

func (s *Tasks) GetTask(ctx context.Context, k *v1.Key) (*v1.Task, error) {
	owner, e := authorize(ctx, s.auth, v1.TaskService_GetTask_FullMethodName)
	if e != nil {
		return nil, e
	}
	j, e := s.find(ctx, owner, k.Id)
	if e != nil {
		return nil, e
	}
	return j.view(), nil
}

func (s *Tasks) ListTasks(ctx context.Context, f *v1.TaskFilter) (*v1.Tasks, error) {
	owner, e := authorize(ctx, s.auth, v1.TaskService_ListTasks_FullMethodName)
	if e != nil {
		return nil, e
	}
	if f.Limit < 0 {
		return nil, invalid
	}
	q := s.db.WithContext(ctx).Where("owner=? AND seq>?", owner, f.After)
	if f.Kind != "" {
		q = q.Where("kind=?", f.Kind)
	}
	if f.State != "" {
		q = q.Where("state=?", f.State)
	}
	var rows []job
	n := page(f.Limit)
	if e = q.Omit("input", "output").Order("seq").Limit(n + 1).Find(&rows).Error; e != nil {
		return nil, safe(e)
	}
	out := &v1.Tasks{}
	if len(rows) > n {
		out.Next = rows[n-1].Seq
		rows = rows[:n]
	}
	for i := range rows {
		out.Tasks = append(out.Tasks, rows[i].view())
	}
	return out, nil
}

func (s *Tasks) ListHistory(ctx context.Context, f *v1.HistoryRequest) (*v1.History, error) {
	owner, e := authorize(ctx, s.auth, v1.TaskService_ListHistory_FullMethodName)
	if e != nil {
		return nil, e
	}
	if f.Limit < 0 {
		return nil, invalid
	}
	if _, e = s.find(ctx, owner, f.Id); e != nil {
		return nil, e
	}
	var rows []entry
	n := page(f.Limit)
	if e = s.db.WithContext(ctx).Where("job=? AND seq>?", f.Id, f.After).Order("seq").Limit(n + 1).Find(&rows).Error; e != nil {
		return nil, safe(e)
	}
	out := &v1.History{}
	if len(rows) > n {
		out.Next = rows[n-1].Seq
		rows = rows[:n]
	}
	for _, r := range rows {
		out.Entries = append(out.Entries, &v1.Entry{State: r.State, Action: r.Action, Attempt: r.Attempt, At: timestamppb.New(r.At)})
	}
	return out, nil
}

func (s *Tasks) ControlTask(ctx context.Context, a *v1.Action) (*v1.Task, error) {
	owner, e := authorize(ctx, s.auth, v1.TaskService_ControlTask_FullMethodName)
	if e != nil {
		return nil, e
	}
	if a.Action == "retry" {
		j, e := s.find(ctx, owner, a.Id)
		if e != nil {
			return nil, e
		}
		if j.State != failed {
			return nil, conflict
		}
		return s.enqueue(ctx, owner, &v1.CreateRequest{Kind: j.Kind, RequestId: j.ID, Input: unpack(j.Input)}, "retry")
	}
	return s.change(ctx, owner, a.Id, a.Action)
}

var lock = clause.Locking{Strength: "UPDATE"}

func (s *Tasks) change(ctx context.Context, owner, id, action string) (*v1.Task, error) {
	var j job
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if e := tx.Clauses(lock).Where("owner=? AND id=?", owner, id).Take(&j).Error; e != nil {
			return e
		}
		now, e := clock(tx)
		if e != nil {
			return e
		}
		switch {
		case action == "pause" && (j.State == pending || j.State == running || j.State == retrying):
			j.State = paused
		case action == "resume" && j.State == paused:
			j.State = pending
			j.Due = now
		case action == "cancel" && j.State == cancelled:
			return nil
		case action == "cancel" && j.State != succeeded && j.State != failed:
			j.State = cancelled
		default:
			return conflict
		}
		j.Token = ""
		j.Updated = now
		return save(tx, &j, action)
	})
	if err != nil {
		return nil, safe(err)
	}
	return j.view(), nil
}
