package outbox

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type instruments struct {
	appended, deliveries, retries, dead, recovered metric.Int64Counter
	duration                                       metric.Float64Histogram
	labels                                         metric.MeasurementOption
}

func newInstruments(route Route) instruments {
	meter := otel.Meter("github.com/lwbio/kit/outbox")
	var m instruments
	m.labels = metric.WithAttributes(attribute.String("transport", route.Transport), attribute.String("destination", route.Destination))
	m.appended, _ = meter.Int64Counter("outbox.append.total")
	m.deliveries, _ = meter.Int64Counter("outbox.delivery.total")
	m.retries, _ = meter.Int64Counter("outbox.retry.total")
	m.dead, _ = meter.Int64Counter("outbox.dead.total")
	m.recovered, _ = meter.Int64Counter("outbox.lease.recovered.total")
	m.duration, _ = meter.Float64Histogram("outbox.delivery.duration", metric.WithUnit("s"))
	return m
}
func (m instruments) record(ctx context.Context, result Outcome, elapsed time.Duration, err error) {
	outcome := "delivered"
	switch {
	case err != nil:
		outcome = "writeback_error"
	case result == OutcomeRetry:
		outcome = "retry"
		m.retries.Add(ctx, 1, m.labels)
	case result == OutcomeDead:
		outcome = "dead"
		m.dead.Add(ctx, 1, m.labels)
	}
	label := metric.WithAttributes(attribute.String("outcome", outcome))
	m.deliveries.Add(ctx, 1, m.labels, label)
	m.duration.Record(ctx, elapsed.Seconds(), m.labels, label)
}
