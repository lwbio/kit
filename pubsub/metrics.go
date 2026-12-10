package pubsub

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const instrumentationName = "github.com/lwbio/kit/pubsub"

type moduleMetrics struct {
	publishes, deliveries, handlers, retries, deadLetters          metric.Int64Counter
	publishDuration, publishWait, processDuration, handlerDuration metric.Float64Histogram
	inFlight                                                       metric.Int64UpDownCounter
	namespace                                                      string
	subscriptionRecoveryAttempts                                   metric.Int64Counter
	subscriptionRecoveryDuration                                   metric.Float64Histogram
	subscriptionRecovering                                         metric.Int64UpDownCounter
}

func newModuleMetrics(provider metric.MeterProvider, namespace string) (*moduleMetrics, error) {
	if provider == nil {
		provider = otel.GetMeterProvider()
	}
	meter := provider.Meter(instrumentationName)
	m := &moduleMetrics{namespace: namespace}
	var errs []error
	counter := func(name, description string) metric.Int64Counter {
		c, err := meter.Int64Counter(name, metric.WithDescription(description), metric.WithUnit("{message}"))
		errs = append(errs, err)
		return c
	}
	duration := func(name, description string) metric.Float64Histogram {
		h, err := meter.Float64Histogram(name, metric.WithDescription(description), metric.WithUnit("s"),
			metric.WithExplicitBucketBoundaries(.0001, .0005, .001, .005, .01, .05, .1, .5, 1, 5, 10, 30))
		errs = append(errs, err)
		return h
	}
	m.publishes = counter("pubsub.publish.count", "Publish attempts, including API rejections and transfers")
	m.deliveries = counter("pubsub.process.count", "Delivery processing attempts, including redeliveries")
	m.handlers = counter("pubsub.handler.count", "Business handler invocations")
	m.retries = counter("pubsub.retry.count", "Confirmed transfers to retry queues")
	m.deadLetters = counter("pubsub.dead_letter.count", "Confirmed transfers to dead-letter queues")
	var err error
	m.publishDuration = duration("pubsub.publish.duration", "Publish latency including lane wait and broker confirmation")
	m.publishWait = duration("pubsub.publish.wait.duration", "Time waiting for the serial publish lane, including canceled waits")
	m.processDuration = duration("pubsub.process.duration", "Delivery latency including handler, transfers and acknowledgment")
	m.handlerDuration = duration("pubsub.handler.duration", "Business handler latency")
	m.inFlight, err = meter.Int64UpDownCounter("pubsub.process.in_flight", metric.WithUnit("{message}"))
	errs = append(errs, err)
	m.subscriptionRecoveryAttempts, err = meter.Int64Counter("pubsub.subscription.recovery.attempts", metric.WithUnit("{attempt}"))
	errs = append(errs, err)
	m.subscriptionRecoveryDuration = duration("pubsub.subscription.recovery.duration", "Consume channel recovery duration including backoff")
	m.subscriptionRecovering, err = meter.Int64UpDownCounter("pubsub.subscription.recovering", metric.WithUnit("{subscription}"))
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("create pubsub metrics: %w", err)
	}
	return m, nil
}

func (m *moduleMetrics) attrs(kind, subscription string) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("pubsub.namespace", m.namespace)}
	if kind != "" {
		switch kind {
		case string(Event):
		default:
			kind = "unknown"
		}
		attrs = append(attrs, attribute.String("pubsub.kind", kind))
	}
	if subscription != "" {
		attrs = append(attrs, attribute.String("pubsub.subscription", subscription))
	}
	return attrs
}

func publishOutcome(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, ErrUnknown):
		return "unknown"
	case errors.Is(err, ErrUnroutable):
		return "unroutable"
	case errors.Is(err, ErrNack):
		return "nack"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "error"
	}
}

func (m *moduleMetrics) recordPublish(ctx context.Context, kind string, start time.Time, err error) {
	attrs := append(m.attrs(kind, ""), attribute.String("pubsub.outcome", publishOutcome(err)))
	opt := metric.WithAttributes(attrs...)
	m.publishes.Add(ctx, 1, opt)
	m.publishDuration.Record(ctx, time.Since(start).Seconds(), opt)
}

// Stats is a point-in-time snapshot. Counters include internal retry/dead-letter publishes.
type Stats struct {
	Published, Unroutable, Unknown, Retries, DeadLetters, InFlight int64
}

type moduleStats struct {
	published, unroutable, unknown, retries, deadLetters, inFlight atomic.Int64
}

func (s *moduleStats) snapshot() Stats {
	return Stats{Published: s.published.Load(), Unroutable: s.unroutable.Load(), Unknown: s.unknown.Load(), Retries: s.retries.Load(), DeadLetters: s.deadLetters.Load(), InFlight: s.inFlight.Load()}
}

type PublisherStats struct{ Published, Unroutable, Unknown int64 }

func (p *Publisher) Stats() PublisherStats {
	return PublisherStats{Published: p.stats.published.Load(), Unroutable: p.stats.unroutable.Load(), Unknown: p.stats.unknown.Load()}
}
func (s *Subscriber) Stats() Stats { return s.stats.snapshot() }

type ConnectionStats struct{ Reconnects int64 }

func (r *Runtime) Stats() ConnectionStats { return ConnectionStats{Reconnects: r.reconnects.Load()} }

type connectionMetrics struct {
	attempts metric.Int64Counter
	duration metric.Float64Histogram
}

func newConnectionMetrics(provider metric.MeterProvider) (*connectionMetrics, error) {
	if provider == nil {
		provider = otel.GetMeterProvider()
	}
	meter := provider.Meter(instrumentationName)
	attempts, a := meter.Int64Counter("pubsub.recovery.attempts", metric.WithUnit("{attempt}"))
	duration, b := meter.Float64Histogram("pubsub.recovery.duration", metric.WithUnit("s"))
	if err := errors.Join(a, b); err != nil {
		return nil, err
	}
	return &connectionMetrics{attempts: attempts, duration: duration}, nil
}
func (m *connectionMetrics) attempt(ctx context.Context, err error) {
	m.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("pubsub.outcome", publishOutcome(err))))
}
func (m *connectionMetrics) recovered(ctx context.Context, duration time.Duration) {
	m.duration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("pubsub.outcome", "success")))
}
