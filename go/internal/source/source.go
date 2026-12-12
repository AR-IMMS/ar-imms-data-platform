package source

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/resilience"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

// ExtractRequest describes one extraction job for an experiment.
type ExtractRequest struct {
	TaskID      string
	RunID       string
	ExpKey      storage.ExperimentKey
	RunDir      string
	FixtureDir  string
	WindowStart time.Time
	WindowEnd   time.Time
	Step        time.Duration
	CodeVersion string
	RateWindow  string
}

// ExtractResult reports the committed L0 manifest directories created by an extractor.
type ExtractResult struct {
	ManifestDirs []string
	PrimaryDir   string
}

// Extractor ingests one upstream signal into L0 raw snapshots + _MANIFEST.json.
type Extractor interface {
	Extract(ctx context.Context, store storage.Store, bundle *config.Bundle, req ExtractRequest) (ExtractResult, error)
}

// SnapToGrid snaps start down and end up to multiples of step in UTC.
func SnapToGrid(start, end time.Time, step time.Duration) (time.Time, time.Time) {
	if step <= 0 {
		step = 15 * time.Second
	}
	stepMs := step.Milliseconds()
	startMs := (start.UTC().UnixMilli() / stepMs) * stepMs
	endUnix := end.UTC().UnixMilli()
	endMs := ((endUnix + stepMs - 1) / stepMs) * stepMs
	if endMs <= startMs {
		endMs = startMs + stepMs
	}
	return time.UnixMilli(startMs).UTC(), time.UnixMilli(endMs).UTC()
}

// CompressGzip compresses data with deterministic gzip settings.
func CompressGzip(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		_ = gw.Close()
		return nil, err
	}
	if err := gw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecompressGzip inflates a gzipped L0 snapshot.
func DecompressGzip(data []byte) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	return io.ReadAll(gr)
}

// HTTPClient executes rate-limited, retried HTTP GET requests.
type HTTPClient struct {
	Client  *http.Client
	Limiter *resilience.Limiter
	Policy  resilience.RetryPolicy
}

// NewHTTPClient builds an HTTPClient from a SourceDefinition.
func NewHTTPClient(src config.SourceDefinition) *HTTPClient {
	timeout := 30 * time.Second
	if src.Spec.RequestTimeout != "" {
		if d, err := time.ParseDuration(src.Spec.RequestTimeout); err == nil && d > 0 {
			timeout = d
		}
	}
	pol := resilience.DefaultRetryPolicy()
	if src.Spec.Retry != nil {
		if src.Spec.Retry.MaxAttempts > 0 {
			pol.MaxAttempts = src.Spec.Retry.MaxAttempts
		}
		if d, err := time.ParseDuration(src.Spec.Retry.BaseBackoff); err == nil && d > 0 {
			pol.BaseBackoff = d
		}
		if d, err := time.ParseDuration(src.Spec.Retry.MaxBackoff); err == nil && d > 0 {
			pol.MaxBackoff = d
		}
	}
	lim := resilience.NewLimiter(src.Spec.RateLimitRPS, src.Spec.MaxConcurrency)
	return &HTTPClient{
		Client:  &http.Client{Timeout: timeout},
		Limiter: lim,
		Policy:  pol,
	}
}

// GetBytes performs a rate-limited, retried GET request and returns the raw response body.
func (h *HTTPClient) GetBytes(ctx context.Context, rawURL string) ([]byte, error) {
	var body []byte
	err := resilience.Do(ctx, h.Policy, func(c context.Context) error {
		rel, err := h.Limiter.Acquire(c)
		if err != nil {
			return err
		}
		defer rel()

		req, err := http.NewRequestWithContext(c, http.MethodGet, rawURL, nil)
		if err != nil {
			return &resilience.PermanentError{Err: err}
		}
		resp, err := h.Client.Do(req)
		if err != nil {
			return err
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			return rerr
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := string(b)
			if len(snippet) > 256 {
				snippet = snippet[:256]
			}
			return &resilience.HTTPStatusError{
				StatusCode: resp.StatusCode,
				URL:        rawURL,
				Body:       strings.TrimSpace(snippet),
			}
		}
		body = b
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", rawURL, err)
	}
	return body, nil
}
