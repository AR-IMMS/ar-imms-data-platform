package parquetio

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/parquet-go/parquet-go"
)

// WriteFile encodes rows as ZSTD Parquet with fixed writer settings and writes atomically via store.
func WriteFile[T any](ctx context.Context, store storage.Store, relPath string, rows []T) (storage.ArtifactRef, error) {
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[T](
		&buf,
		parquet.Compression(&parquet.Zstd),
		parquet.PageBufferSize(256*1024),
	)
	if len(rows) > 0 {
		if _, err := w.Write(rows); err != nil {
			_ = w.Close()
			return storage.ArtifactRef{}, fmt.Errorf("write parquet rows %s: %w", relPath, err)
		}
	}
	if err := w.Close(); err != nil {
		return storage.ArtifactRef{}, fmt.Errorf("close parquet writer %s: %w", relPath, err)
	}

	data := buf.Bytes()
	sha, err := store.WriteAtomic(ctx, relPath, data)
	if err != nil {
		return storage.ArtifactRef{}, err
	}
	return storage.ArtifactRef{
		Path:      relPath,
		SHA256:    sha,
		SizeBytes: int64(len(data)),
	}, nil
}

// ReadFile reads all typed rows from a Parquet file stored in store.
func ReadFile[T any](ctx context.Context, store storage.Store, relPath string) ([]T, error) {
	data, err := store.Read(ctx, relPath)
	if err != nil {
		return nil, err
	}
	r := parquet.NewGenericReader[T](bytes.NewReader(data))
	defer r.Close()

	n := int(r.NumRows())
	if n == 0 {
		return nil, nil
	}
	out := make([]T, n)
	readTotal := 0
	for readTotal < n {
		k, err := r.Read(out[readTotal:])
		readTotal += k
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("read parquet %s: %w", relPath, err)
		}
	}
	return out[:readTotal], nil
}
