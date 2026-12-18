package idem

import "time"

type options struct {
	retention, processing, finalize time.Duration
	prefix                          string
	redis                           bool
}

// Option configures an executor at construction.
type Option func(*options)

func WithRetention(d time.Duration) Option { return func(o *options) { o.retention = d } }
func WithPrefix(prefix string) Option      { return func(o *options) { o.redis = true; o.prefix = prefix } }

// WithProcessingTimeout sets the Redis lease. Active callbacks renew every third of the lease.
func WithProcessingTimeout(d time.Duration) Option {
	return func(o *options) { o.redis = true; o.processing = d }
}
func WithFinalizeTimeout(d time.Duration) Option {
	return func(o *options) { o.redis = true; o.finalize = d }
}

func configure(redis bool, opts []Option) options {
	o := options{retention: 30 * 24 * time.Hour, processing: 30 * time.Second, finalize: 2 * time.Second, prefix: "idem:requests:"}
	for _, opt := range opts {
		opt(&o)
	}
	if !redis && o.redis {
		panic("idem: Redis option on SQL executor")
	}
	if o.retention < time.Millisecond || o.finalize <= 0 || o.processing < time.Millisecond {
		panic("idem: invalid timeout or retention")
	}
	return o
}
