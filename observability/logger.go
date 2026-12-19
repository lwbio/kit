// Package observability configures shared process telemetry and HTTP instrumentation.
package observability

import (
	"github.com/go-kratos/kratos/contrib/otel/v3/tracing"
	"github.com/go-kratos/kratos/v3/log"
	"github.com/lwbio/kit/project"
	"io"
	"log/slog"
)

func NewLogger(out io.Writer) *slog.Logger {
	return log.NewLogger(
		slog.NewJSONHandler(out, &slog.HandlerOptions{
			AddSource:   true,
			ReplaceAttr: Redact,
			Level:       slog.LevelInfo,
		}),
		log.WithExtractor(tracing.TraceAttrs),
	).With(
		slog.String("service.id", project.ID),
		slog.String("service.name", project.Name),
		slog.String("service.version", project.Version),
	)
}
