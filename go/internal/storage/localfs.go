package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

// LocalFS implements Store over a root directory using atomic temp-write + fsync + rename.
type LocalFS struct {
	rootAbs string

	// BeforeRenameHook is an optional test hook invoked after fsync and before os.Rename.
	BeforeRenameHook func(tmpPath, finalPath string) error
}

// NewLocalFS constructs a LocalFS rooted at rootDir (creating it if needed).
func NewLocalFS(rootDir string) (*LocalFS, error) {
	if strings.TrimSpace(rootDir) == "" {
		return nil, errors.New("storage: rootDir is required")
	}
	abs, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, fmt.Errorf("resolve rootDir: %w", err)
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir rootDir %s: %w", abs, err)
	}
	return &LocalFS{rootAbs: abs}, nil
}

// Root returns the absolute root path on disk.
func (l *LocalFS) Root() string {
	return l.rootAbs
}

func (l *LocalFS) resolve(relPath string) (string, error) {
	if relPath == "" || strings.HasPrefix(relPath, "/") || strings.HasPrefix(relPath, "\\") {
		return "", fmt.Errorf("%w: %s", ErrInvalidPath, relPath)
	}
	cleaned := filepath.Clean(filepath.FromSlash(relPath))
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: %s", ErrInvalidPath, relPath)
	}
	full := filepath.Join(l.rootAbs, cleaned)
	relCheck, err := filepath.Rel(l.rootAbs, full)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: %s", ErrInvalidPath, relPath)
	}
	return full, nil
}

func (l *LocalFS) Read(ctx context.Context, relPath string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	full, err := l.resolve(relPath)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(full)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, relPath)
	}
	return b, err
}

func (l *LocalFS) WriteAtomic(ctx context.Context, relPath string, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	full, err := l.resolve(relPath)
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(full)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("mkdir %s: %w", dir, err)
	}

	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", fmt.Errorf("rand temp suffix: %w", err)
	}
	tmpPath := filepath.Join(dir, fmt.Sprintf(".%s.tmp-%s", filepath.Base(full), hex.EncodeToString(rnd[:])))

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
	if err != nil {
		return "", fmt.Errorf("create temp %s: %w", tmpPath, err)
	}

	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return "", fmt.Errorf("write temp %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return "", fmt.Errorf("fsync temp %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close temp %s: %w", tmpPath, err)
	}

	if l.BeforeRenameHook != nil {
		if err := l.BeforeRenameHook(tmpPath, full); err != nil {
			return "", err
		}
	}

	if err := os.Rename(tmpPath, full); err != nil {
		return "", fmt.Errorf("atomic rename %s -> %s: %w", tmpPath, full, err)
	}
	cleanupTmp = false

	// Best-effort directory sync on POSIX; Windows handles rename metadata atomically.
	if runtime.GOOS != "windows" {
		if df, derr := os.Open(dir); derr == nil {
			_ = df.Sync()
			_ = df.Close()
		}
	}

	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func (l *LocalFS) Exists(ctx context.Context, relPath string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	full, err := l.resolve(relPath)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(full)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func (l *LocalFS) List(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	startPath := l.rootAbs
	if prefix != "" && prefix != "." {
		resolved, err := l.resolve(prefix)
		if err != nil {
			return nil, err
		}
		startPath = resolved
	}
	if _, err := os.Stat(startPath); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	var out []string
	err := filepath.WalkDir(startPath, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		// Never expose uncommitted temp files to readers/listers.
		if IsTempFilename(d.Name()) {
			return nil
		}
		rel, err := filepath.Rel(l.rootAbs, p)
		if err != nil {
			return err
		}
		out = append(out, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

func (l *LocalFS) Delete(ctx context.Context, relPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	full, err := l.resolve(relPath)
	if err != nil {
		return err
	}
	err = os.Remove(full)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (l *LocalFS) Stat(ctx context.Context, relPath string) (FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	full, err := l.resolve(relPath)
	if err != nil {
		return FileInfo{}, err
	}
	st, err := os.Stat(full)
	if errors.Is(err, os.ErrNotExist) {
		return FileInfo{}, fmt.Errorf("%w: %s", ErrNotFound, relPath)
	}
	if err != nil {
		return FileInfo{}, err
	}
	return FileInfo{
		Path:    filepath.ToSlash(relPath),
		Size:    st.Size(),
		ModTime: st.ModTime().UTC(),
	}, nil
}

// IsTempFilename reports whether name matches WriteAtomic's temporary file naming convention.
func IsTempFilename(name string) bool {
	return strings.HasPrefix(name, ".") && strings.Contains(name, ".tmp-")
}
