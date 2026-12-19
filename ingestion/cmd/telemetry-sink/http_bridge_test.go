package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOTLPHTTPBridgeRejectsProtobufAndAcceptsJSONAndGzip(t *testing.T) {
	var gotSubject string
	var gotPayload []byte

	h := NewOTLPHTTPHandler(func(_ context.Context, subject string, payload []byte) error {
		gotSubject = subject
		gotPayload = payload
		return nil
	})

	// 1. Reject binary protobuf with 415
	reqProto := httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewReader([]byte{0x0a, 0x01}))
	reqProto.Header.Set("Content-Type", "application/x-protobuf")
	wProto := httptest.NewRecorder()
	h.ServeHTTP(wProto, reqProto)
	if wProto.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for protobuf, got %d", wProto.Code)
	}

	// 2. Accept plain application/json on /v1/metrics
	bodyJSON := []byte(`{"resourceMetrics":[]}`)
	reqJSON := httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewReader(bodyJSON))
	reqJSON.Header.Set("Content-Type", "application/json")
	wJSON := httptest.NewRecorder()
	h.ServeHTTP(wJSON, reqJSON)
	if wJSON.Code != http.StatusOK || gotSubject != "otel.metrics" || string(gotPayload) != string(bodyJSON) {
		t.Fatalf("unexpected JSON response: code=%d subj=%q payload=%q", wJSON.Code, gotSubject, string(gotPayload))
	}

	// 3. Accept gzip-compressed application/json on /v1/logs
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(`{"resourceLogs":[]}`))
	_ = gw.Close()

	reqGz := httptest.NewRequest(http.MethodPost, "/v1/logs", &gzBuf)
	reqGz.Header.Set("Content-Type", "application/json")
	reqGz.Header.Set("Content-Encoding", "gzip")
	wGz := httptest.NewRecorder()
	h.ServeHTTP(wGz, reqGz)
	if wGz.Code != http.StatusOK || gotSubject != "otel.logs" || string(gotPayload) != `{"resourceLogs":[]}` {
		t.Fatalf("unexpected gzip JSON response: code=%d subj=%q payload=%q", wGz.Code, gotSubject, string(gotPayload))
	}
}
