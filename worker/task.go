package worker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Handler must honor cancellation and tolerate repeated calls.
type Handler func(context.Context) error

type Kind string

const (
	KindOnce       Kind = "once"
	KindEvery      Kind = "every"
	KindCron       Kind = "cron"
	KindContinuous Kind = "continuous"
)

// Task is a declaration validated by Register.
type Task struct {
	name                    string
	kind                    Kind
	run                     Handler
	interval, timeout       time.Duration
	spec                    string
	location                *time.Location
	schedule                cron.Schedule
	immediate, distributed  bool
	version                 string
	retries                 int
	retry, restart, maximum time.Duration
	middleware              []Middleware
	invalid                 string
}

type TaskOption func(*Task)

func newTask(kind Kind, name string, h Handler, opts []TaskOption) Task {
	t := Task{kind: kind, name: name, run: h, location: time.Local, immediate: true, restart: time.Second, maximum: 30 * time.Second}
	for _, opt := range opts {
		if opt == nil {
			t.invalid = "nil option"
			break
		}
		opt(&t)
	}
	return t
}

// Once runs once per worker, or per version when distributed.
func Once(name string, h Handler, opts ...TaskOption) Task { return newTask(KindOnce, name, h, opts) }

// Every schedules fixed intervals and skips overlapping ticks.
func Every(name string, interval time.Duration, h Handler, opts ...TaskOption) Task {
	t := newTask(KindEvery, name, h, opts)
	t.interval = interval
	return t
}

// Cron accepts five fields, starting with minute.
func Cron(name, spec string, h Handler, opts ...TaskOption) Task {
	t := newTask(KindCron, name, h, opts)
	t.spec = spec
	return t
}

// Continuous restarts after each return, including a successful return.
func Continuous(name string, h Handler, opts ...TaskOption) Task {
	return newTask(KindContinuous, name, h, opts)
}

// WithTimeout sets a separate deadline on each invocation.
func WithTimeout(d time.Duration) TaskOption {
	return func(t *Task) {
		if d <= 0 {
			t.invalid = "timeout must be positive"
		}
		t.timeout = d
	}
}

// WithRetry allows n additional attempts with exponential backoff.
func WithRetry(n int, initial time.Duration) TaskOption {
	return func(t *Task) {
		if t.kind == KindContinuous || n < 0 || initial <= 0 {
			t.invalid = "invalid retry policy"
		}
		t.retries = n
		t.retry = initial
	}
}

// WithDistributed enables coordination. Only Once accepts a version (default v1).
func WithDistributed(version ...string) TaskOption {
	return func(t *Task) {
		if len(version) > 1 || len(version) == 1 && (t.kind != KindOnce || strings.TrimSpace(version[0]) == "") {
			t.invalid = "invalid distributed version"
			return
		}
		t.distributed = true
		if t.kind == KindOnce {
			t.version = "v1"
			if len(version) == 1 {
				t.version = version[0]
			}
		}
	}
}

// WithImmediate controls the first Every tick (default true).
func WithImmediate(enabled bool) TaskOption {
	return func(t *Task) {
		if t.kind != KindEvery {
			t.invalid = "immediate requires Every"
		}
		t.immediate = enabled
	}
}

// WithLocation sets the Cron time zone (default time.Local).
func WithLocation(loc *time.Location) TaskOption {
	return func(t *Task) {
		if t.kind != KindCron || loc == nil {
			t.invalid = "invalid cron location"
		}
		t.location = loc
	}
}

// WithRestartBackoff configures Continuous restart delays.
func WithRestartBackoff(initial, max time.Duration) TaskOption {
	return func(t *Task) {
		if t.kind != KindContinuous || initial <= 0 || max < initial {
			t.invalid = "invalid restart backoff"
		}
		t.restart = initial
		t.maximum = max
	}
}

// WithTaskMiddleware wraps the handler inside worker middleware.
func WithTaskMiddleware(m ...Middleware) TaskOption {
	return func(t *Task) { t.middleware = append(t.middleware, m...) }
}

func (t *Task) validate(c Coordinator) error {
	switch {
	case t.invalid != "":
		return fmt.Errorf("%s", t.invalid)
	case strings.TrimSpace(t.name) == "" || t.run == nil:
		return fmt.Errorf("name and handler are required")
	case t.distributed && c == nil:
		return fmt.Errorf("missing coordinator")
	}
	for _, m := range t.middleware {
		if m == nil {
			return fmt.Errorf("nil middleware")
		}
	}
	switch t.kind {
	case KindEvery:
		if t.interval <= 0 || t.distributed && t.interval < time.Millisecond {
			return fmt.Errorf("invalid interval")
		}
	case KindCron:
		if len(strings.Fields(t.spec)) != 5 || strings.Contains(t.spec, "TZ=") {
			return fmt.Errorf("expected five cron fields")
		}
		s, err := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow).Parse(t.spec)
		if err != nil {
			return err
		}
		t.schedule = s
	case KindOnce, KindContinuous:
	default:
		return fmt.Errorf("unknown kind")
	}
	return nil
}
