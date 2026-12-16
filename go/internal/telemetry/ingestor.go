package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

const maxOTLPBodyBytes = 8 << 20

var errBodyTooLarge = errors.New("OTLP body too large")

// Publisher abstracts JetStream publishing so Ingestor can be unit-tested cleanly.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

// JetStreamPublisher publishes raw OTLP JSON payloads to NATS JetStream.
type JetStreamPublisher struct {
	js jetstream.JetStream
}

// NewJetStreamPublisher creates a JetStreamPublisher backed by js.
func NewJetStreamPublisher(js jetstream.JetStream) (*JetStreamPublisher, error) {
	if js == nil {
		return nil, fmt.Errorf("jetstream client is required")
	}
	return &JetStreamPublisher{js: js}, nil
}

// Publish sends data synchronously to subject on JetStream.
func (p *JetStreamPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	_, err := p.js.Publish(ctx, subject, data)
	return err
}

type signalRoute struct {
	subject string
	rootKey string
}

var signalRoutes = map[string]signalRoute{
	"/v1/metrics": {subject: bus.SubjectTelemetryMetrics, rootKey: "resourceMetrics"},
	"/v1/logs":    {subject: bus.SubjectTelemetryLogs, rootKey: "resourceLogs"},
	"/v1/traces":  {subject: bus.SubjectTelemetryTraces, rootKey: "resourceSpans"},
}

// Ingestor receives OTLP/HTTP JSON payloads and publishes them into NATS JetStream.
type Ingestor struct {
	pub Publisher
}

// NewIngestor constructs an Ingestor HTTP handler.
func NewIngestor(pub Publisher) (*Ingestor, error) {
	if pub == nil {
		return nil, fmt.Errorf("publisher is required")
	}
	return &Ingestor{pub: pub}, nil
}

// ServeHTTP handles /healthz and /v1/{metrics,logs,traces} OTLP/HTTP JSON requests.
func (h *Ingestor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		}
		return
	}

	route, ok := signalRoutes[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		http.Error(w, "application/json content-type required", http.StatusUnsupportedMediaType)
		return
	}

	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if encoding != "" && encoding != "identity" && encoding != "gzip" {
		http.Error(w, "unsupported content-encoding", http.StatusUnsupportedMediaType)
		return
	}

	if r.ContentLength > maxOTLPBodyBytes {
		http.Error(w, "OTLP body too large", http.StatusRequestEntityTooLarge)
		return
	}

	body, err := readBoundedBody(r.Body, encoding)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			http.Error(w, "OTLP body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid OTLP request body", http.StatusBadRequest)
		return
	}

	if err := validateOTLPJSON(body, route.rootKey); err != nil {
		http.Error(w, "invalid OTLP JSON payload", http.StatusBadRequest)
		return
	}

	if err := h.pub.Publish(r.Context(), route.subject, body); err != nil {
		http.Error(w, "telemetry bus unavailable", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "{}")
}

func readBoundedBody(r io.Reader, encoding string) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxOTLPBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxOTLPBodyBytes {
		return nil, errBodyTooLarge
	}
	if encoding != "gzip" {
		return raw, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	decompressed, err := io.ReadAll(io.LimitReader(gz, maxOTLPBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(decompressed) > maxOTLPBodyBytes {
		return nil, errBodyTooLarge
	}
	return decompressed, nil
}

func validateOTLPJSON(body []byte, rootKey string) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF || doc == nil {
		return fmt.Errorf("OTLP JSON must contain a single JSON object")
	}
	if _, ok := doc[rootKey].([]any); !ok {
		return fmt.Errorf("missing %s array", rootKey)
	}
	return nil
}
