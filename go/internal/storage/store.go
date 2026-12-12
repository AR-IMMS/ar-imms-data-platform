package storage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound    = errors.New("storage: object not found")
	ErrInvalidPath = errors.New("storage: invalid relative path")
)

// FileInfo describes a stored object.
type FileInfo struct {
	Path    string
	Size    int64
	ModTime time.Time
}

// ArtifactRef records an input or output file path, content SHA-256, and byte size.
type ArtifactRef struct {
	Path      string `json:"path"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

// Store abstracts blob/file persistence so LocalFS can be replaced with S3/MinIO later.
type Store interface {
	Read(ctx context.Context, relPath string) ([]byte, error)
	WriteAtomic(ctx context.Context, relPath string, data []byte) (sha256Hex string, err error)
	Exists(ctx context.Context, relPath string) (bool, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, relPath string) error
	Stat(ctx context.Context, relPath string) (FileInfo, error)
}
