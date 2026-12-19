package uploader

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound    = errors.New("uploader: object not found")
	ErrInvalidPath = errors.New("uploader: invalid relative path")
)

// FileInfo describes a stored object.
type FileInfo struct {
	Path    string
	Size    int64
	ModTime time.Time
}

// ArtifactRef records an output file path, content SHA-256, and byte size.
type ArtifactRef struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// Uploader abstracts Parquet blob persistence across LocalFS and Cloudflare R2.
type Uploader interface {
	Read(ctx context.Context, relPath string) ([]byte, error)
	WriteAtomic(ctx context.Context, relPath string, data []byte) (sha256Hex string, err error)
	Exists(ctx context.Context, relPath string) (bool, error)
}
