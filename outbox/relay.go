package outbox

import (
	"context"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"math"
	"math/rand"
	"time"
)

func (o *Outbox) observe(ctx context.Context, v Observation) {
	if o.config.Observer != nil {
		v.Transport = o.route.Transport
		v.Destination = o.route.Destination
		func() { defer func() { _ = recover() }(); o.config.Observer.Observe(ctx, v) }()
	}
}
func (o *Outbox) loop(ctx context.Context) error {
	w := o.config.Worker
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	completed := make(chan struct{}, w.Concurrency)
	active := 0
	tick := time.NewTicker(w.FallbackInterval)
	defer tick.Stop()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	var timerC <-chan time.Time
	reset := func(at *time.Time) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
		if at != nil {
			d := time.Until(*at)
			if d < 25*time.Millisecond {
				d = 25 * time.Millisecond
			}
			timer.Reset(d)
			timerC = timer.C
		}
	}
	var cleanup <-chan time.Time
	if _, ok := o.store.(Cleaner); ok && o.config.Cleanup.Enabled {
		t := time.NewTicker(o.config.Cleanup.Interval)
		defer t.Stop()
		cleanup = t.C
	}
	dirty := true
	for {
		if ctx.Err() != nil {
			break
		}
		if ready, ok := o.transport.(Readiness); ok && dirty && !ready.Ready() {
			dirty = false
			next := time.Now().Add(time.Second)
			reset(&next)
		}
		if dirty && active < w.Concurrency {
			limit := min(w.BatchSize, w.Concurrency-active)
			q, stop := context.WithTimeout(ctx, w.StoreTimeout)
			r, e := o.store.Claim(q, ClaimRequest{o.workerID, limit, w.LeaseDuration})
			stop()
			dirty = false
			if e != nil {
				o.observe(ctx, Observation{Type: "claim.error", Err: e})
				at := time.Now().Add(time.Second)
				reset(&at)
			} else {
				reset(r.NextWakeAt)
				for _, rec := range r.Records {
					active++
					go func(rec Record) { defer func() { completed <- struct{}{} }(); o.dispatch(work, rec) }(rec)
				}
				if len(r.Records) > 0 && active < w.Concurrency {
					dirty = true
					continue
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-o.wake:
			dirty = true
		case <-tick.C:
			dirty = true
		case <-timerC:
			timerC = nil
			dirty = true
		case <-completed:
			active--
			dirty = true
		case <-cleanup:
			c := o.store.(Cleaner)
			q, stop := context.WithTimeout(ctx, w.StoreTimeout)
			_, e := c.Purge(q, o.config.Cleanup.Retention, o.config.Cleanup.BatchSize)
			stop()
			o.observe(ctx, Observation{Type: "cleanup", Err: e})
		}
	}
	deadline := time.NewTimer(w.ShutdownTimeout)
	defer deadline.Stop()
	for active > 0 {
		select {
		case <-completed:
			active--
		case <-deadline.C:
			cancel()
			return fmt.Errorf("outbox: shutdown timeout with %d in-flight deliveries", active)
		}
	}
	return nil
}
func (o *Outbox) dispatch(ctx context.Context, r Record) {
	start := time.Now()
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(r.Message.Headers))
	ctx, span := otel.Tracer("github.com/lwbio/kit/outbox").Start(ctx, "outbox.deliver")
	defer span.End()
	span.SetAttributes(attribute.String("messaging.message.id", r.Message.ID), attribute.Int64("outbox.attempt", int64(r.Attempt)))
	if r.Recovered {
		o.metrics.recovered.Add(ctx, 1, o.metrics.labels)
	}

	q, cancel := context.WithTimeout(ctx, o.config.Worker.DeliveryTimeout)
	e := func() (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("transport panic: %v", p)
			}
		}()
		return o.transport.Deliver(q, r.Message)
	}()
	cancel()
	res := o.result(r, e)
	q, cancel = context.WithTimeout(ctx, o.config.Worker.StoreTimeout)
	err := o.store.Complete(q, res)
	cancel()
	o.metrics.record(ctx, res.Outcome, time.Since(start), err)
	if failure := errors.Join(e, err); failure != nil {
		span.RecordError(failure)
		span.SetStatus(codes.Error, "delivery failed")
	}
	o.observe(ctx, Observation{Type: "complete", MessageID: r.Message.ID, Topic: r.Message.Topic, Attempt: r.Attempt, Duration: time.Since(start), Err: errors.Join(e, err)})
}
func (o *Outbox) result(r Record, e error) CompleteRequest {
	v := CompleteRequest{RecordID: r.ID, LockToken: r.LockToken, Outcome: OutcomeDelivered}
	if e == nil {
		return v
	}
	v.Outcome = OutcomeRetry
	v.FailureDelta = 1
	v.ErrorCode = "DELIVERY_FAILED"
	v.ErrorMessage = e.Error()
	var de *DeliveryError
	if errors.As(e, &de) {
		v.ErrorCode = de.Code
		if de.Kind == DeliveryErrorInfrastructure {
			v.FailureDelta = 0
		}
		if de.Kind == DeliveryErrorPermanent {
			v.Outcome = OutcomeDead
		}
	}
	if v.FailureDelta > 0 && r.Failures+v.FailureDelta >= o.config.Retry.MaxFailures {
		v.Outcome = OutcomeDead
	}
	if v.Outcome == OutcomeRetry {
		c := o.config.Retry
		n := math.Min(float64(c.MaxInterval), float64(c.InitialInterval)*math.Pow(c.Multiplier, float64(r.Failures)))
		n *= 1 + c.Jitter*(2*rand.Float64()-1)
		v.RetryAfter = time.Duration(math.Min(float64(c.MaxInterval), n))
	}
	return v
}
