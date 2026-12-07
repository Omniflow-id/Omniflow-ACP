package server

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// WithAccessLogger enables one access log entry for each HTTP request.
func WithAccessLogger(logger *slog.Logger) Option {
	return func(s *Server) { s.accessLogger = logger }
}

type accessLogKey struct{}

type chatAccessLog struct {
	model   string
	mode    string
	outcome string
	usage   *openAIUsage
}

func (s *Server) serveWithAccessLog(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	response := &accessLogResponse{ResponseWriter: w}
	var chat chatAccessLog
	r = r.WithContext(context.WithValue(r.Context(), accessLogKey{}, &chat))

	defer func() {
		attrs := []slog.Attr{
			slog.String("method", r.Method),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		}
		if method, route, ok := strings.Cut(r.Pattern, " "); ok && (method == r.Method || r.Method == http.MethodHead && method == http.MethodGet) {
			attrs = append(attrs, slog.String("route", route))
		}
		canceled := r.Context().Err() != nil
		if response.status != 0 {
			attrs = append(attrs, slog.Int("status", response.status))
		}
		if chat.model != "" {
			attrs = append(attrs, slog.String("model", chat.model), slog.String("mode", chat.mode))
		}
		if chat.outcome != "" {
			if canceled && chat.outcome != "completed" {
				chat.outcome = "canceled"
			}
			attrs = append(attrs, slog.String("outcome", chat.outcome))
		}
		if chat.usage != nil {
			attrs = append(attrs,
				slog.Int("prompt_tokens", chat.usage.PromptTokens),
				slog.Int("completion_tokens", chat.usage.CompletionTokens),
				slog.Int("total_tokens", chat.usage.TotalTokens),
			)
		}
		s.accessLogger.LogAttrs(r.Context(), slog.LevelInfo, "http_request", attrs...)
	}()

	s.serveHTTP(response, r)
}

type accessLogResponse struct {
	http.ResponseWriter
	status int
}

func (r *accessLogResponse) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *accessLogResponse) WriteHeader(status int) {
	if r.status == 0 && status >= 200 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *accessLogResponse) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(data)
}

func (r *accessLogResponse) Flush() { _ = r.FlushError() }

func (r *accessLogResponse) FlushError() error {
	err := http.NewResponseController(r.ResponseWriter).Flush()
	if err == nil && r.status == 0 {
		r.status = http.StatusOK
	}
	return err
}
