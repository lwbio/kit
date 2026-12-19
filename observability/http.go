package observability

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/felixge/httpsnoop"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Kratos resolves the route inside the HTTP filter. Use the template, never
// user-supplied paths or query parameters, for metric labels and access logs.
func Route(next middleware.Handler) middleware.Handler {
	return func(ctx context.Context, req any) (any, error) {
		tr, _ := transport.FromServerContext(ctx)
		if ht, ok := tr.(khttp.Transporter); ok {
			route := ht.PathTemplate()
			label := attribute.String("http.route", route)
			labels, _ := otelhttp.LabelerFromContext(ctx)
			labels.Add(label)
			span := trace.SpanFromContext(ctx)
			span.SetName(ht.Request().Method + " " + route)
			span.SetAttributes(label)
		}
		return next(ctx, req)
	}
}

func HTTP(next http.Handler) http.Handler {
	handler := otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := httpsnoop.CaptureMetrics(next, w, r)
		labels, _ := otelhttp.LabelerFromContext(r.Context())
		route := "unmatched"
		for _, label := range labels.Get() {
			if label.Key == "http.route" {
				route = label.Value.AsString()
				break
			}
		}
		slog.InfoContext(r.Context(), "http request", "method", r.Method, "route", route,
			"request_id", r.Header.Get("X-Request-ID"),
			"status", result.Code, "duration", result.Duration, "bytes", result.Written)
	}), "http.server")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics", "/healthz", "/readyz":
			next.ServeHTTP(w, r)
		default:
			handler.ServeHTTP(w, r)
		}
	})
}
