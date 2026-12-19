package uploader

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestLocalFSAtomicWriteCrashSafety(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	lfs, err := NewLocalFS(root)
	if err != nil {
		t.Fatal(err)
	}

	rel := "normalized/table=metrics/dt=2026-12-19/part-1.parquet"
	if _, err := lfs.WriteAtomic(ctx, rel, []byte("v1-payload")); err != nil {
		t.Fatal(err)
	}

	lfs.BeforeRenameHook = func(tmpPath, finalPath string) error {
		return errors.New("simulated crash before rename")
	}
	if _, err := lfs.WriteAtomic(ctx, rel, []byte("v2-corrupt")); err == nil {
		t.Fatalf("expected error from BeforeRenameHook")
	}
	lfs.BeforeRenameHook = nil

	got, err := lfs.Read(ctx, rel)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "v1-payload" {
		t.Fatalf("expected v1-payload, got %q", string(got))
	}
	files, err := lfs.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0] != rel {
		t.Fatalf("unexpected listed files: %v", files)
	}
}

func TestPathTraversalRejected(t *testing.T) {
	ctx := context.Background()
	lfs, err := NewLocalFS(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"../escape", "a/../../escape", "/abs/path"} {
		if _, err := lfs.WriteAtomic(ctx, bad, []byte("x")); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("expected ErrInvalidPath for %q, got %v", bad, err)
		}
	}
}

func TestR2ConfigValidation(t *testing.T) {
	if _, err := NewR2Uploader(R2Config{}); err == nil {
		t.Fatalf("expected error for empty R2Config")
	}
	u, err := NewR2Uploader(R2Config{
		Endpoint:        "https://example.r2.cloudflarestorage.com",
		Bucket:          "ar-imms-telemetry",
		AccessKeyID:     "key",
		SecretAccessKey: "secret",
		Prefix:          "/prod/",
	})
	if err != nil {
		t.Fatal(err)
	}
	if key, err := u.keyFor("metrics/part-1.parquet"); err != nil || key != "prod/metrics/part-1.parquet" {
		t.Fatalf("unexpected key: %q err=%v", key, err)
	}
}

func TestR2UploaderMockS3RoundTrip(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	objects := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		key := r.URL.Path
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			objects[key] = body
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			data, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodHead:
			if _, ok := objects[key]; !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	u, err := NewR2Uploader(R2Config{
		Endpoint:        srv.URL,
		Bucket:          "ar-imms",
		AccessKeyID:     "test-key",
		SecretAccessKey: "test-secret",
		Prefix:          "env-dev",
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	rel := "telemetry/v1/metrics/dt=2026-12-19/part-1.parquet"
	exists, err := u.Exists(ctx, rel)
	if err != nil || exists {
		t.Fatalf("expected exists=false before put, got exists=%v err=%v", exists, err)
	}

	payload := []byte("PAR1-mock-zstd")
	sha, err := u.WriteAtomic(ctx, rel, payload)
	if err != nil || sha == "" {
		t.Fatalf("WriteAtomic failed: sha=%q err=%v", sha, err)
	}

	exists, err = u.Exists(ctx, rel)
	if err != nil || !exists {
		t.Fatalf("expected exists=true after put, got exists=%v err=%v", exists, err)
	}

	got, err := u.Read(ctx, rel)
	if err != nil || string(got) != string(payload) {
		t.Fatalf("Read mismatch: got=%q err=%v", string(got), err)
	}
	if _, err := u.Read(ctx, "telemetry/v1/metrics/missing.parquet"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
