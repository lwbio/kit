// Package guard provides shared HTTP and gRPC admission control.
// Each Gate represents one named budget across processes using the same MySQL database.
package guard

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/felixge/httpsnoop"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Config struct {
	Name                      string
	Rate                      float64
	Burst, Parallel, Failures int
	Lease, Cooldown           time.Duration
	// Shed can reject lower priority work before consuming any budget.
	Shed   func(context.Context) bool
	Failed func(error) bool
}
type Gate struct {
	db     *gorm.DB
	cfg    Config
	events metric.Int64Counter
}
type bucket struct {
	Name      string `gorm:"type:varbinary(128);primaryKey"`
	Tokens    float64
	Last      time.Time `gorm:"precision:6"`
	Failures  int
	OpenUntil *time.Time `gorm:"precision:6"`
	Probe     string
	Epoch     uint64
}

func (bucket) TableName() string { return "kit_guard_buckets" }

type permit struct {
	ID    string    `gorm:"size:36;primaryKey"`
	Name  string    `gorm:"type:varbinary(128);index:guard_expiry"`
	Until time.Time `gorm:"precision:6;index:guard_expiry"`
}

func (permit) TableName() string { return "kit_guard_permits" }

func New(db *gorm.DB, c Config) (*Gate, error) {
	if db == nil || c.Name == "" || len(c.Name) > 128 || c.Rate < 0 || c.Rate > 0 && c.Burst <= 0 || c.Parallel < 1 || c.Lease < time.Second || c.Failures < 0 || c.Failures > 0 && c.Cooldown <= 0 {
		return nil, errors.New("guard: invalid configuration")
	}
	counter, e := otel.Meter("github.com/lwbio/kit/guard").Int64Counter("kit.guard.admissions")
	if e != nil {
		return nil, e
	}
	return &Gate{db: db, cfg: c, events: counter}, nil
}

func (g *Gate) Migrate(ctx context.Context) error {
	return g.db.WithContext(ctx).AutoMigrate(&bucket{}, &permit{})
}

var rejected = status.Error(codes.ResourceExhausted, "admission rejected")
var unavailable = status.Error(codes.Unavailable, "admission unavailable")

func (g *Gate) observe(ctx context.Context, label string) {
	g.events.Add(ctx, 1, metric.WithAttributes(attribute.String("result", label)))
}

func (g *Gate) locked(ctx context.Context, fn func(*gorm.DB, *bucket, time.Time) error) error {
	return g.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		seed := bucket{Name: g.cfg.Name, Tokens: float64(g.cfg.Burst), Last: time.Now().UTC()}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&seed).Error; err != nil {
			return err
		}
		var b bucket
		if e := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("name=?", g.cfg.Name).Take(&b).Error; e != nil {
			return e
		}
		var now time.Time
		if e := tx.Raw("SELECT UTC_TIMESTAMP(6)").Scan(&now).Error; e != nil {
			return e
		}
		if e := fn(tx, &b, now); e != nil {
			return e
		}
		return tx.Save(&b).Error
	})
}

// Do renews the concurrency permit for the lifetime of fn. Handlers must
// observe cancellation, including when a partition prevents lease renewal.
func (g *Gate) Do(ctx context.Context, fn func(context.Context) error) (result error) {
	c := g.cfg
	if c.Shed != nil && c.Shed(ctx) {
		g.observe(ctx, "shed")
		return rejected
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	id := uuid.NewString()
	var epoch uint64
	reason := "busy"
	e := g.locked(ctx, func(tx *gorm.DB, b *bucket, now time.Time) error {
		if e := tx.Where("name=? AND until<=?", c.Name, now).Delete(&permit{}).Error; e != nil {
			return e
		}
		if b.OpenUntil != nil {
			reason = "open"
			if b.OpenUntil.After(now) {
				return rejected
			}
			if b.Probe != "" {
				var n int64
				if e := tx.Model(&permit{}).Where("id=?", b.Probe).Count(&n).Error; e != nil {
					return e
				}
				if n != 0 {
					return rejected
				}
			}
			b.Probe = id
		}
		var n int64
		if e := tx.Model(&permit{}).Where("name=?", c.Name).Count(&n).Error; e != nil {
			return e
		}
		if n >= int64(c.Parallel) {
			return rejected
		}
		if c.Rate > 0 {
			b.Tokens = min(float64(c.Burst), b.Tokens+max(0, now.Sub(b.Last).Seconds())*c.Rate)
			if b.Tokens < 1 {
				reason = "rate"
				return rejected
			}
			b.Tokens--
			b.Last = now
		}
		epoch = b.Epoch
		return tx.Create(&permit{ID: id, Name: c.Name, Until: now.Add(c.Lease)}).Error
	})
	if e == rejected {
		g.observe(ctx, reason)
		return e
	}
	if e != nil {
		g.observe(ctx, "error")
		return unavailable
	}
	g.observe(ctx, "allowed")
	call, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(c.Lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-call.Done():
				return
			case <-ticker.C:
				renew, stop := context.WithTimeout(call, c.Lease/3)
				r := g.db.WithContext(renew).Model(&permit{}).Where("id=? AND until>UTC_TIMESTAMP(6)", id).UpdateColumn("until", gorm.Expr("UTC_TIMESTAMP(6)+INTERVAL ? MICROSECOND", c.Lease.Microseconds()))
				stop()
				if r.Error != nil || r.RowsAffected != 1 {
					cancel()
					return
				}
			}
		}
	}()
	complete := false
	defer func() {
		lost := call.Err() != nil && ctx.Err() == nil
		cancel()
		<-done
		if lost {
			result = unavailable
		}
		finish, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		failure := !complete || status.Code(result) == codes.Unavailable || status.Code(result) == codes.Internal
		if c.Failed != nil && complete {
			failure = c.Failed(result)
		}
		e := g.locked(finish, func(tx *gorm.DB, b *bucket, now time.Time) error {
			res := tx.Where("id=? AND until>?", id, now).Delete(&permit{})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 || c.Failures == 0 || b.Epoch != epoch || b.Probe != "" && b.Probe != id {
				return nil
			}
			if ctx.Err() != nil {
				b.Probe = ""
				return nil
			}
			if !failure {
				b.Failures = 0
				b.OpenUntil = nil
				b.Probe = ""
				return nil
			}
			b.Failures++
			if b.Failures >= c.Failures {
				until := now.Add(c.Cooldown)
				b.OpenUntil = &until
				b.Probe = ""
				b.Epoch++
			}
			return nil
		})
		if e != nil {
			g.observe(finish, "release_error")
		}
	}()
	result = fn(call)
	complete = true
	return result
}

func (g *Gate) Middleware() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, r any) (out any, err error) {
			err = g.Do(ctx, func(c context.Context) error { var e error; out, e = next(c, r); return e })
			return
		}
	}
}

func (g *Gate) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (out any, err error) {
		err = g.Do(ctx, func(c context.Context) error { var e error; out, e = next(c, req); return e })
		return
	}
}

type stream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s stream) Context() context.Context { return s.ctx }

func (g *Gate) Stream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		return g.Do(ss.Context(), func(c context.Context) error { return next(srv, stream{ss, c}) })
	}
}

func (g *Gate) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called := false
		e := g.Do(r.Context(), func(ctx context.Context) error {
			called = true
			metrics := httpsnoop.CaptureMetrics(next, w, r.WithContext(ctx))
			if metrics.Code >= 500 {
				return unavailable
			}
			return nil
		})
		if !called {
			code := http.StatusServiceUnavailable
			if status.Code(e) == codes.ResourceExhausted {
				code = http.StatusTooManyRequests
			}
			http.Error(w, http.StatusText(code), code)
		}
	})
}
