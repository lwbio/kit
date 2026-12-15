package outbox

import "time"

type WorkerConfig struct {
	Concurrency, BatchSize                                                          int
	FallbackInterval, LeaseDuration, DeliveryTimeout, StoreTimeout, ShutdownTimeout time.Duration
}
type RetryConfig struct {
	MaxFailures                  uint32
	InitialInterval, MaxInterval time.Duration
	Multiplier, Jitter           float64
}
type CleanupConfig struct {
	Enabled             bool
	Interval, Retention time.Duration
	BatchSize           int
}
type Config struct {
	WriteOnly, RelayOnly bool
	Worker               WorkerConfig
	Retry                RetryConfig
	Cleanup              CleanupConfig
	Observer             Observer
	MaxBodyBytes         int
}
type Option func(*Config) error

func DefaultConfig() Config {
	return Config{
		Worker: WorkerConfig{
			Concurrency: 2, BatchSize: 2, FallbackInterval: 30 * time.Second,
			LeaseDuration: time.Minute, DeliveryTimeout: 10 * time.Second,
			StoreTimeout: 5 * time.Second, ShutdownTimeout: 15 * time.Second,
		},
		Retry: RetryConfig{
			MaxFailures: 10, InitialInterval: 10 * time.Second, MaxInterval: 10 * time.Minute,
			Multiplier: 2, Jitter: .2,
		},
		Cleanup:      CleanupConfig{Enabled: true, Interval: 6 * time.Hour, Retention: 30 * 24 * time.Hour, BatchSize: 100},
		MaxBodyBytes: 1 << 20,
	}
}
func WithWriteOnly() Option { return func(c *Config) error { c.WriteOnly = true; return nil } }
func WithRelayOnly() Option { return func(c *Config) error { c.RelayOnly = true; return nil } }
func WithMaxFailures(n uint32) Option {
	return func(c *Config) error { c.Retry.MaxFailures = n; return nil }
}
func WithRetention(d time.Duration) Option {
	return func(c *Config) error { c.Cleanup.Retention = d; return nil }
}
func WithConfig(v Config) Option { return func(c *Config) error { *c = v; return nil } }
func WithConcurrency(v int) Option {
	return func(c *Config) error { c.Worker.Concurrency = v; return nil }
}
func WithBatchSize(v int) Option { return func(c *Config) error { c.Worker.BatchSize = v; return nil } }
func WithFallbackInterval(v time.Duration) Option {
	return func(c *Config) error { c.Worker.FallbackInterval = v; return nil }
}
func WithLeaseDuration(v time.Duration) Option {
	return func(c *Config) error { c.Worker.LeaseDuration = v; return nil }
}
func WithDeliveryTimeout(v time.Duration) Option {
	return func(c *Config) error { c.Worker.DeliveryTimeout = v; return nil }
}
func WithRetry(v RetryConfig) Option     { return func(c *Config) error { c.Retry = v; return nil } }
func WithCleanup(v CleanupConfig) Option { return func(c *Config) error { c.Cleanup = v; return nil } }
func WithObserver(v Observer) Option     { return func(c *Config) error { c.Observer = v; return nil } }
func (c Config) valid() bool {
	w, r, k := c.Worker, c.Retry, c.Cleanup
	return w.Concurrency > 0 && w.BatchSize > 0 && w.FallbackInterval > 0 &&
		w.StoreTimeout > 0 && w.DeliveryTimeout > 0 && w.ShutdownTimeout > 0 &&
		w.LeaseDuration > w.DeliveryTimeout+2*w.StoreTimeout &&
		r.MaxFailures > 0 && r.InitialInterval > 0 && r.MaxInterval >= r.InitialInterval &&
		r.Multiplier >= 1 && r.Jitter >= 0 && r.Jitter <= 1 && c.MaxBodyBytes > 0 &&
		(!k.Enabled || (k.Interval > 0 && k.Retention > 0 && k.BatchSize > 0))
}

// WithMaxBodyBytes bounds each serialized message body.
func WithMaxBodyBytes(n int) Option {
	return func(c *Config) error { c.MaxBodyBytes = n; return nil }
}
