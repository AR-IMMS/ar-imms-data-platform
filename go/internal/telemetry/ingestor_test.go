package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/bus"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func startEmbeddedNATS(t *testing.T, storeDir string) (*server.Server, *nats.Conn, jetstream.JetStream) {
	t.Helper()
	opts := &server.Options{
		Host:                   "127.0.0.1",
		Port:                   -1,
		JetStream:              true,
		StoreDir:               storeDir,
		DisableJetStreamBanner: true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new nats server: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatalf("nats server not ready")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		ns.Shutdown()
		t.Fatalf("nats connect: %v", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("jetstream new: %v", err)
	}
	return ns, nc, js
}

type failingPublisher struct{ err error }

func (f failingPublisher) Publish(context.Context, string, []byte) error { return f.err }

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func TestIngestorPublishesMetricsLogsTracesToJetStream(t *testing.T) {
	ctx := context.Background()
	ns, nc, js := startEmbeddedNATS(t, t.TempDir())
	defer func() {
		nc.Close()
		ns.Shutdown()
	}()

	if err := bus.Provision(ctx, js, bus.DefaultProvisionOptions()); err != nil {
		t.Fatalf("provision: %v", err)
	}
	pub, err := NewJetStreamPublisher(js)
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	ing, err := NewIngestor(pub)
	if err != nil {
		t.Fatalf("new ingestor: %v", err)
	}

	cases := []struct {
		path    string
		subject string
		body    string
		gzip    bool
	}{
		{
			path:    "/v1/metrics",
			subject: bus.SubjectTelemetryMetrics,
			body:    `{"resourceMetrics":[{"resource":{"attributes":[{"key":"node_id","value":{"stringValue":"node-1"}}]}}]}`,
		},
		{
			path:    "/v1/logs",
			subject: bus.SubjectTelemetryLogs,
			body:    `{"resourceLogs":[{"resource":{"attributes":[{"key":"node_id","value":{"stringValue":"node-2"}}]}}]}`,
			gzip:    true,
		},
		{
			path:    "/v1/traces",
			subject: bus.SubjectTelemetryTraces,
			body:    `{"resourceSpans":[{"resource":{"attributes":[{"key":"node_id","value":{"stringValue":"node-3"}}]}}]}`,
		},
	}

	for _, tc := range cases {
		payload := []byte(tc.body)
		if tc.gzip {
			payload = gzipBytes(t, payload)
		}
		req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		if tc.gzip {
			req.Header.Set("Content-Encoding", "gzip")
		}
		rec := httptest.NewRecorder()
		ing.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", tc.path, rec.Code, rec.Body.String())
		}
		if strings.TrimSpace(rec.Body.String()) != "{}" {
			t.Fatalf("%s unexpected response body: %s", tc.path, rec.Body.String())
		}
	}

	for _, tc := range cases {
		cons, err := js.CreateOrUpdateConsumer(ctx, bus.StreamTelemetry, jetstream.ConsumerConfig{
			FilterSubject: tc.subject,
			DeliverPolicy: jetstream.DeliverAllPolicy,
		})
		if err != nil {
			t.Fatalf("consumer for %s: %v", tc.subject, err)
		}
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			t.Fatalf("fetch %s: %v", tc.subject, err)
		}
		var count int
		for msg := range batch.Messages() {
			count++
			if string(msg.Data()) != tc.body {
				t.Fatalf("%s payload mismatch: got=%s want=%s", tc.subject, string(msg.Data()), tc.body)
			}
			_ = msg.Ack()
		}
		if count != 1 {
			t.Fatalf("%s expected 1 message, got %d", tc.subject, count)
		}
	}
}

func TestIngestorErrorPaths(t *testing.T) {
	pub := failingPublisher{err: errors.New("nats down")}
	ing, err := NewIngestor(pub)
	if err != nil {
		t.Fatal(err)
	}

	// Healthcheck
	hRec := httptest.NewRecorder()
	ing.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", hRec.Code)
	}

	tests := []struct {
		name        string
		method      string
		path        string
		contentType string
		encoding    string
		body        []byte
		wantStatus  int
	}{
		{
			name:        "unknown path",
			method:      http.MethodPost,
			path:        "/v1/unknown",
			contentType: "application/json",
			body:        []byte(`{}`),
			wantStatus:  http.StatusNotFound,
		},
		{
			name:        "wrong method",
			method:      http.MethodGet,
			path:        "/v1/metrics",
			contentType: "application/json",
			wantStatus:  http.StatusMethodNotAllowed,
		},
		{
			name:        "wrong content type",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/x-protobuf",
			body:        []byte(`{}`),
			wantStatus:  http.StatusUnsupportedMediaType,
		},
		{
			name:        "unsupported encoding",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/json",
			encoding:    "br",
			body:        []byte(`{}`),
			wantStatus:  http.StatusUnsupportedMediaType,
		},
		{
			name:        "oversized body",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/json",
			body:        bytes.Repeat([]byte("a"), maxOTLPBodyBytes+1),
			wantStatus:  http.StatusRequestEntityTooLarge,
		},
		{
			name:        "malformed json",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/json",
			body:        []byte(`{not-json`),
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "multi object json",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/json",
			body:        []byte(`{"resourceMetrics":[]}{"extra":1}`),
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "missing signal root key",
			method:      http.MethodPost,
			path:        "/v1/logs",
			contentType: "application/json",
			body:        []byte(`{"resourceMetrics":[]}`),
			wantStatus:  http.StatusBadRequest,
		},
		{
			name:        "publisher unavailable",
			method:      http.MethodPost,
			path:        "/v1/metrics",
			contentType: "application/json",
			body:        []byte(`{"resourceMetrics":[]}`),
			wantStatus:  http.StatusServiceUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, bytes.NewReader(tc.body))
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			if tc.encoding != "" {
				req.Header.Set("Content-Encoding", tc.encoding)
			}
			rec := httptest.NewRecorder()
			ing.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}
