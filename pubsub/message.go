package pubsub

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/lwbio/kit/pubsub/internal/protocol"
	"github.com/lwbio/kit/pubsub/internal/transport"
)

type Message = protocol.Message
type Kind = protocol.Kind

const (
	Event = protocol.Event
)

var (
	ErrUnavailable    = transport.ErrUnavailable
	ErrUnknown        = transport.ErrUnknown
	ErrUnroutable     = transport.ErrUnroutable
	ErrNack           = transport.ErrNack
	ErrClosed         = errors.New("pubsub: closed")
	ErrAlreadyStarted = errors.New("pubsub: already started")
)

// Failure contains a safe public error, never an internal error or stack trace.
type Failure struct{ Code, Message string }

func (e *Failure) Error() string { return e.Code + ": " + e.Message }
func Permanent(code, message string) error {
	if code == "" {
		code = "PERMANENT_FAILURE"
	}
	return &Failure{Code: code, Message: message}
}

type retryable struct{ error }

func (e retryable) Unwrap() error { return e.error }

// Retryable requests another delivery within the subscription's retry budget.
// Only use it when repeating the work is safe. Redis releases the claim on
// this signal. Retryable(nil) returns nil. Ordinary errors go to dead letters.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return retryable{err}
}

func isRetryable(err error) bool {
	// A permanent failure takes precedence. A marker on one branch of a
	// joined error cannot authorize replay of the other branches.
	var failure *Failure
	if errors.As(err, &failure) {
		return false
	}
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if _, ok := cause.(retryable); ok {
			return true
		}
	}
	return false
}

type Handler func(context.Context, Message) error

// Middleware wraps a consumer handler. Configuration order is outermost first.
// A nil error means successful processing, including when next is not called.
type Middleware func(Handler) Handler

type deliveryKey struct{}
type delivery struct {
	message Message
	queue   string
}

// MessageFromContext exposes stable IDs and attempt metadata to typed handlers.
// Treat the returned message and its headers as read-only.
func MessageFromContext(ctx context.Context) (Message, bool) {
	d, ok := ctx.Value(deliveryKey{}).(delivery)
	return d.message, ok
}

type Subscription struct {
	Identity string
	Kind     Kind
	// Operation is the exact event identity. BindingKeys filter routing keys.
	Operation             string
	BindingKeys           []string
	explicitIdentity      bool
	Handler               Handler
	Concurrency, Prefetch int
	// Nil selects 1s,10s,60s; an empty non-nil slice disables business retries.
	Retries    []time.Duration
	Middleware []Middleware
}

// HandlerIdentity uses the full package/function name and rejects anonymous functions.
func HandlerIdentity(handler any) (string, error) {
	v := reflect.ValueOf(handler)
	if !v.IsValid() || v.Kind() != reflect.Func || v.IsNil() {
		return "", fmt.Errorf("handler must be a non-nil function")
	}
	f := runtime.FuncForPC(v.Pointer())
	if f == nil {
		return "", fmt.Errorf("handler identity unavailable")
	}
	name := strings.TrimSuffix(f.Name(), "-fm")
	if regexp.MustCompile(`\.func[0-9]+(?:\.|$)`).MatchString(name) {
		return "", fmt.Errorf("anonymous handler requires WithSubscription")
	}
	return name, nil
}

type SubscriptionOption func(*Subscription)

func WithSubscription(name string) SubscriptionOption {
	return func(s *Subscription) { s.Identity = name; s.explicitIdentity = true }
}

// WithBindingKeys selects topic bindings; omitted keys default to #.
func WithBindingKeys(keys ...string) SubscriptionOption {
	snapshot := append([]string{}, keys...)
	return func(s *Subscription) { s.BindingKeys = append([]string{}, snapshot...) }
}

func WithConcurrency(workers, prefetch int) SubscriptionOption {
	return func(s *Subscription) { s.Concurrency = workers; s.Prefetch = prefetch }
}

// WithRetries sets the shared delay schedule for explicit handler retries
// and transient idempotency errors. Passing no delays disables retries.
func WithRetries(delays ...time.Duration) SubscriptionOption {
	return func(s *Subscription) { s.Retries = append([]time.Duration{}, delays...) }
}

// WithMiddleware appends subscription middleware inside Subscriber middleware.
func WithMiddleware(middleware ...Middleware) SubscriptionOption {
	snapshot := append([]Middleware(nil), middleware...)
	return func(s *Subscription) { s.Middleware = append(s.Middleware, snapshot...) }
}

// Compose once at registration; invocation remains inside the runtime's panic
// recovery and instrumentation. Factory failures are startup configuration errors.
func wrapHandler(handler Handler, middleware []Middleware) (wrapped Handler, err error) {
	defer func() {
		if recover() != nil {
			wrapped, err = nil, fmt.Errorf("middleware factory panicked")
		}
	}()
	for _, m := range middleware {
		if m == nil {
			return nil, fmt.Errorf("nil subscription middleware")
		}
	}
	for i := len(middleware) - 1; i >= 0; i-- {
		handler = middleware[i](handler)
		if handler == nil {
			return nil, fmt.Errorf("middleware returned a nil handler")
		}
	}
	return handler, nil
}
