package main

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// PublishFunc publishes raw OTLP JSON bytes to a NATS JetStream subject.
type PublishFunc func(ctx context.Context, subject string, payload []byte) error

// NewOTLPHTTPHandler builds an HTTP handler accepting OTLP JSON (/v1/metrics, /v1/logs)
// from OTel Gateway (encoding: json) and forwarding to NATS JetStream.
func NewOTLPHTTPHandler(pub PublishFunc) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	handleSignal := func(subject string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			ct := strings.ToLower(r.Header.Get("Content-Type"))
			if !strings.Contains(ct, "json") {
				http.Error(w, "Content-Type must be application/json (configure otel-gateway encoding: json)", http.StatusUnsupportedMediaType)
				return
			}
			var reader io.Reader = io.LimitReader(r.Body, 16<<20)
			if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
				gz, err := gzip.NewReader(reader)
				if err != nil {
					http.Error(w, "invalid gzip body", http.StatusBadRequest)
					return
				}
				defer gz.Close()
				reader = io.LimitReader(gz, 32<<20)
			}
			payload, err := io.ReadAll(reader)
			if err != nil {
				http.Error(w, "read body failed", http.StatusBadRequest)
				return
			}
			if len(payload) == 0 {
				http.Error(w, "empty payload", http.StatusBadRequest)
				return
			}
			if err := pub(r.Context(), subject, payload); err != nil {
				http.Error(w, "publish to NATS failed", http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	}

	mux.HandleFunc("POST /v1/metrics", handleSignal("otel.metrics"))
	mux.HandleFunc("POST /v1/logs", handleSignal("otel.logs"))
	return mux
}

// NewOTLPHTTPServer wraps NewOTLPHTTPHandler with JetStream publishing and safe timeouts.
func NewOTLPHTTPServer(addr string, js jetstream.JetStream) *http.Server {
	pub := func(ctx context.Context, subject string, payload []byte) error {
		_, err := js.Publish(ctx, subject, payload)
		return err
	}
	return &http.Server{
		Addr:              addr,
		Handler:           NewOTLPHTTPHandler(pub),
		ReadHeaderTimeout: 5 * time.Second,
	}
}
