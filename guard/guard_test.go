package guard

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestSharedGuard(t *testing.T) {
	dsn := os.Getenv("KIT_CONTROL_DSN")
	if dsn == "" {
		t.Skip("requires disposable MySQL")
	}
	db, e := gorm.Open(mysql.Open(dsn))
	if e != nil {
		t.Fatal(e)
	}
	pool, _ := db.DB()
	defer pool.Close()
	cfg := Config{Name: uuid.NewString(), Parallel: 1, Failures: 1, Cooldown: time.Minute, Lease: time.Second}
	a, e := New(db, cfg)
	if e != nil {
		t.Fatal(e)
	}
	b, _ := New(db, cfg)
	if e = a.Migrate(t.Context()); e != nil {
		t.Fatal(e)
	}
	serve := b.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
		if w.Code != want {
			t.Fatal(w.Code, want)
		}
	}
	entered := make(chan struct{})
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_, e := a.Unary()(ctx, nil, &grpc.UnaryServerInfo{}, func(c context.Context, _ any) (any, error) { close(entered); <-c.Done(); return nil, c.Err() })
		done <- e
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no permit")
	}
	time.Sleep(1200 * time.Millisecond)
	check(429)
	cancel()
	<-done
	check(200)
	_ = a.Do(t.Context(), func(context.Context) error { return status.Error(codes.Unavailable, "down") })
	check(429)
	if e = db.Model(&bucket{}).Where("name=?", cfg.Name).Update("open_until", time.Now().Add(-time.Minute)).Error; e != nil {
		t.Fatal(e)
	}
	check(200)
	check(200)
	cfg.Name = uuid.NewString()
	cfg.Rate = .01
	cfg.Burst = 1
	rate, _ := New(db, cfg)
	ok := func(context.Context) error { return nil }
	if rate.Do(t.Context(), ok) != nil || rate.Do(t.Context(), ok) != rejected {
		t.Fatal("token accounting")
	}
}
