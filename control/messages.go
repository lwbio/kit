// Package control provides authenticated MySQL task and outbox administration.
package control

import (
	"context"
	"errors"
	"regexp"
	"time"

	"github.com/go-kratos/kratos/v3/transport/http"
	v1 "github.com/lwbio/kit/control/v1"
	"github.com/lwbio/kit/outbox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"
)

// Authorize checks a full RPC name. For tasks it must return the authenticated
// owner. Outbox access is administrative and applies to the entire bound route.
type Authorize func(context.Context, string) (string, error)

func authorize(ctx context.Context, auth Authorize, method string) (string, error) {
	if auth == nil {
		return "", status.Error(codes.PermissionDenied, "access denied")
	}
	owner, e := auth(ctx, method)
	if e != nil {
		return "", e
	}
	if owner == "" || len(owner) > 128 {
		return "", status.Error(codes.Unauthenticated, "identity required")
	}
	return owner, nil
}

var invalid = status.Error(codes.InvalidArgument, "invalid request")
var missing = status.Error(codes.NotFound, "not found")
var conflict = status.Error(codes.FailedPrecondition, "invalid transition or stale lease")

func safe(e error) error {
	if e == nil {
		return nil
	}
	if errors.Is(e, gorm.ErrRecordNotFound) {
		return missing
	}
	if e == invalid || e == missing || e == conflict {
		return e
	}
	if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
		return status.FromContextError(e).Err()
	}
	return status.Error(codes.Unavailable, "storage unavailable")
}

func page(n int32) int {
	if n <= 0 {
		return 50
	}
	return min(int(n), 200)
}

type Requeuer interface {
	Requeue(context.Context, string) error
}

type Messages struct {
	v1.UnimplementedOutboxServiceServer
	DB        *gorm.DB
	Route     outbox.Route
	Relay     Requeuer
	Authorize Authorize
}

func (m *Messages) Register(g grpc.ServiceRegistrar, h *http.Server) {
	if g != nil {
		v1.RegisterOutboxServiceServer(g, m)
	}
	if h != nil {
		v1.RegisterOutboxServiceHTTPServer(h, m)
	}
}

var states = []string{"PENDING", "PROCESSING", "DELIVERED", "DEAD"}

const project = "JSON_UNQUOTE(JSON_EXTRACT(headers,'$.kit_project'))"
const resource = "JSON_UNQUOTE(JSON_EXTRACT(headers,'$.kit_resource'))"

func (m *Messages) query(ctx context.Context, method string, f *v1.MessageFilter) (*gorm.DB, error) {
	if _, e := authorize(ctx, m.Authorize, method); e != nil {
		return nil, e
	}
	if m.DB == nil || m.Route.Transport == "" || m.Route.Destination == "" || f.Limit < 0 {
		return nil, invalid
	}
	q := m.DB.WithContext(ctx).Table("outbox_messages").Where("transport=? AND destination=?", m.Route.Transport, m.Route.Destination)
	for k, v := range map[string]string{project: f.Project, resource: f.Resource, "topic": f.Topic} {
		if v != "" {
			q = q.Where(k+"=?", v)
		}
	}
	if f.State != "" {
		for i, s := range states {
			if f.State == s {
				return q.Where("status=?", i), nil
			}
		}
		return nil, invalid
	}
	return q, nil
}

type messageRow struct {
	ID                                                 uint64
	MessageID, Topic, Project, Resource, LastErrorCode string
	Status                                             int
	AttemptCount                                       uint32
	CreatedAt                                          time.Time
}

var codePattern = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,47}$")

func (r messageRow) message() *v1.Message {
	reason := ""
	if codePattern.MatchString(r.LastErrorCode) {
		reason = r.LastErrorCode
	}
	state := "UNKNOWN"
	if r.Status >= 0 && r.Status < len(states) {
		state = states[r.Status]
	}
	return &v1.Message{Id: r.MessageID, Topic: r.Topic, Project: r.Project, Resource: r.Resource, State: state, FailureCode: reason, Attempts: r.AttemptCount, Created: timestamppb.New(r.CreatedAt)}
}

const columns = "id,message_id,topic,status,attempt_count,last_error_code,created_at," + project + " AS project," + resource + " AS resource"

func (m *Messages) ListMessages(ctx context.Context, f *v1.MessageFilter) (*v1.Messages, error) {
	q, e := m.query(ctx, v1.OutboxService_ListMessages_FullMethodName, f)
	if e != nil {
		return nil, e
	}
	n := page(f.Limit)
	var rows []messageRow
	if e = q.Select(columns).Where("id>?", f.After).Order("id").Limit(n + 1).Scan(&rows).Error; e != nil {
		return nil, safe(e)
	}
	out := &v1.Messages{}
	if len(rows) > n {
		out.Next = rows[n-1].ID
		rows = rows[:n]
	}
	for _, r := range rows {
		out.Messages = append(out.Messages, r.message())
	}
	return out, nil
}

func (m *Messages) GetBacklog(ctx context.Context, f *v1.MessageFilter) (*v1.Backlog, error) {
	q, e := m.query(ctx, v1.OutboxService_GetBacklog_FullMethodName, f)
	if e != nil {
		return nil, e
	}
	var row struct{ Pending, Dead, Oldest int64 }
	e = q.Select("COUNT(IF(status IN (0,1),1,NULL)) pending,COUNT(IF(status=3,1,NULL)) dead,COALESCE(TIMESTAMPDIFF(SECOND,MIN(IF(status IN (0,1),created_at,NULL)),UTC_TIMESTAMP()),0) oldest").Scan(&row).Error
	if e != nil {
		return nil, safe(e)
	}
	return &v1.Backlog{Pending: row.Pending, Dead: row.Dead, OldestSeconds: max(0, row.Oldest)}, nil
}

func lookup(q *gorm.DB, id string) (*v1.Message, error) {
	if id == "" {
		return nil, invalid
	}
	var r messageRow
	if e := q.Select(columns).Where("message_id=?", id).Take(&r).Error; e != nil {
		return nil, safe(e)
	}
	return r.message(), nil
}

func (m *Messages) GetMessage(ctx context.Context, k *v1.Key) (*v1.Message, error) {
	q, e := m.query(ctx, v1.OutboxService_GetMessage_FullMethodName, &v1.MessageFilter{})
	if e != nil {
		return nil, e
	}
	return lookup(q, k.Id)
}

func (m *Messages) retry(ctx context.Context, q *gorm.DB, id string) error {
	msg, e := lookup(q.Session(&gorm.Session{}), id)
	if e != nil {
		return e
	}
	if msg.State != "DEAD" || m.Relay == nil {
		return conflict
	}
	e = m.Relay.Requeue(ctx, id)
	if errors.Is(e, outbox.ErrNotFound) {
		return conflict
	}
	return safe(e)
}

func (m *Messages) RetryMessage(ctx context.Context, k *v1.Key) (*v1.Message, error) {
	q, e := m.query(ctx, v1.OutboxService_RetryMessage_FullMethodName, &v1.MessageFilter{})
	if e != nil {
		return nil, e
	}
	if e = m.retry(ctx, q, k.Id); e != nil {
		return nil, e
	}
	return lookup(q, k.Id)
}

func (m *Messages) RetryMessages(ctx context.Context, k *v1.Keys) (*v1.Results, error) {
	q, e := m.query(ctx, v1.OutboxService_RetryMessages_FullMethodName, &v1.MessageFilter{})
	if e != nil {
		return nil, e
	}
	if len(k.Ids) == 0 || len(k.Ids) > 100 {
		return nil, invalid
	}
	out := &v1.Results{}
	for _, id := range k.Ids {
		e = m.retry(ctx, q, id)
		out.Results = append(out.Results, &v1.Result{Id: id, Code: int32(status.Code(e))})
	}
	return out, nil
}

// PurgeDead is intended for a scheduled internal maintenance handler.
func (m *Messages) PurgeDead(ctx context.Context, age time.Duration, limit int) (int64, error) {
	if age <= 0 || limit <= 0 {
		return 0, invalid
	}
	r := m.DB.WithContext(ctx).Exec("DELETE FROM outbox_messages WHERE transport=? AND destination=? AND status=3 AND updated_at<UTC_TIMESTAMP(6)-INTERVAL ? MICROSECOND LIMIT ?", m.Route.Transport, m.Route.Destination, age.Microseconds(), limit)
	return r.RowsAffected, safe(r.Error)
}
