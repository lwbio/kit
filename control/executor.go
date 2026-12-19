package control

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"gorm.io/gorm"
)

// Execution is a fenced attempt. Handlers must honor cancellation and make
// external side effects idempotent by ID, including after lease recovery.
type Execution struct {
	ID, Owner         string
	Attempt           uint32
	Input, Checkpoint *anypb.Any
	s                 *Tasks
	kind, token       string
}

func (s *Tasks) claim(ctx context.Context) (*Execution, string, error) {
	var selected *Execution
	var parent string
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Serialize only admission, never the handler. Locking reads prevent
		// parallel claimers from observing the same last available slot.
		if e := tx.Clauses(lock).First(&coordinator{}, 1).Error; e != nil {
			return e
		}
		now, e := clock(tx)
		if e != nil {
			return e
		}
		var kinds []string
		for k := range s.defs {
			kinds = append(kinds, k)
		}
		if len(kinds) == 0 {
			return nil
		}
		var active []job
		if e = tx.Select("kind", "mutex").Where("state=? AND lease>?", running, now).Find(&active).Error; e != nil {
			return e
		}
		counts := map[string]int{}
		var busy []string
		for _, j := range active {
			counts[j.Kind]++
			if j.Mutex != "" {
				busy = append(busy, j.Mutex)
			}
		}
		available := kinds[:0]
		for _, k := range kinds {
			if counts[k] < s.defs[k].Parallel {
				available = append(available, k)
			}
		}
		if len(available) == 0 {
			return nil
		}
		q := tx.Clauses(lock).Where("kind IN ? AND ((state IN ? AND due<=?) OR (state=? AND lease<=?))", available, []string{pending, retrying}, now, running, now)
		if len(busy) > 0 {
			q = q.Where("mutex NOT IN ?", busy)
		}
		var j job
		// A minute of waiting offsets one point of priority.
		e = q.Order("DATE_SUB(due, INTERVAL priority MINUTE), seq").Take(&j).Error
		if errors.Is(e, gorm.ErrRecordNotFound) {
			return nil
		}
		if e != nil {
			return e
		}
		action := "claim"
		if j.State == running {
			action = "recover"
		}
		j.Updated = now
		j.Lease = now.Add(s.ttl)
		j.Token = uuid.NewString()
		j.State = running
		j.Attempt++
		j.Failure = ""
		if e = save(tx, &j, action); e != nil {
			return e
		}
		parent = j.Traceparent
		selected = &Execution{ID: j.ID, Owner: j.Owner, Attempt: j.Attempt, Input: unpack(j.Input), Checkpoint: unpack(j.Progress), token: j.Token, kind: j.Kind, s: s}
		return nil
	})
	return selected, parent, safe(err)
}

func (x *Execution) update(ctx context.Context, fn func(*gorm.DB, *job, time.Time) error) error {
	return safe(x.s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var j job
		if e := tx.Clauses(lock).Where("id=?", x.ID).Take(&j).Error; e != nil {
			return e
		}
		now, e := clock(tx)
		if e != nil {
			return e
		}
		if j.State != running || j.Token != x.token || !j.Lease.After(now) {
			return conflict
		}
		j.Updated = now
		return fn(tx, &j, now)
	}))
}

func encode(v, kind proto.Message) ([]byte, error) {
	if v == nil || kind == nil || !v.ProtoReflect().IsValid() || v.ProtoReflect().Descriptor().FullName() != kind.ProtoReflect().Descriptor().FullName() {
		return nil, invalid
	}
	a, e := anypb.New(v)
	if e != nil || len(a.Value) > 1<<20 {
		return nil, invalid
	}
	return proto.Marshal(a)
}

func (x *Execution) Progress(ctx context.Context, v proto.Message) error {
	raw, e := encode(v, x.s.defs[x.kind].Metadata)
	if e != nil {
		return e
	}
	return x.update(ctx, func(tx *gorm.DB, j *job, _ time.Time) error { j.Progress = raw; return save(tx, j, "progress") })
}

func (x *Execution) renew(ctx context.Context) error {
	res := x.s.db.WithContext(ctx).Model(&job{}).Where("id=? AND token=? AND state=? AND lease>UTC_TIMESTAMP(6)", x.ID, x.token, running).UpdateColumn("lease", gorm.Expr("UTC_TIMESTAMP(6)+INTERVAL ? MICROSECOND", x.s.ttl.Microseconds()))
	if res.Error != nil {
		return safe(res.Error)
	}
	if res.RowsAffected != 1 {
		return conflict
	}
	return nil
}

func (x *Execution) finish(ctx context.Context, v proto.Message, failure error) error {
	d := x.s.defs[x.kind]
	var raw []byte
	if failure == nil {
		raw, failure = encode(v, d.Response)
	}
	return x.update(ctx, func(tx *gorm.DB, j *job, now time.Time) error {
		j.Token = ""
		if failure == nil {
			j.State = succeeded
			j.Output = raw
		} else {
			j.Failure = "HANDLER_FAILED"
			if errors.Is(failure, context.DeadlineExceeded) {
				j.Failure = "TIMEOUT"
			}
			j.State = failed
			if j.Attempt <= d.Retries {
				j.State = retrying
				j.Due = now.Add(min(30*time.Minute, time.Second<<min(j.Attempt-1, 11)))
			}
		}
		return save(tx, j, "finish")
	})
}

// RunOne is suitable for a worker.Continuous handler. A handler failure is
// represented by persisted state, not a second scheduler-level retry.
func (s *Tasks) RunOne(ctx context.Context) error {
	x, parent, e := s.claim(ctx)
	if e != nil {
		return e
	}
	if x == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
			return nil
		}
	}
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
	ctx, span := otel.Tracer("github.com/lwbio/kit/control").Start(ctx, "task.run")
	defer span.End()
	d := s.defs[x.kind]
	run, cancel := context.WithTimeout(ctx, d.Timeout)
	defer cancel()
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(s.ttl / 3)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-run.Done():
				done <- nil
				return
			case <-ticker.C:
				renew, release := context.WithTimeout(ctx, s.ttl/3)
				e := x.renew(renew)
				release()
				if e != nil {
					cancel()
					done <- e
					return
				}
			}
		}
	}()
	result, err := invoke(run, d.Run, x)
	close(stop)
	if e = <-done; e != nil {
		return e
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if run.Err() != nil {
		err = run.Err()
	}
	return x.finish(ctx, result, err)
}

func invoke(ctx context.Context, handler func(context.Context, *Execution) (proto.Message, error), x *Execution) (v proto.Message, e error) {
	defer func() {
		if recover() != nil {
			e = errors.New("task panic")
		}
	}()
	return handler(ctx, x)
}
