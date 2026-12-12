package storage

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// CleanStaleTemps removes leftover WriteAtomic temp files older than maxAge.
func CleanStaleTemps(ctx context.Context, rootDir string, maxAge time.Duration, now func() time.Time) (int, error) {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	if _, err := os.Stat(rootDir); os.IsNotExist(err) {
		return 0, nil
	}
	cutoff := now().Add(-maxAge)
	removed := 0
	err := filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || !IsTempFilename(d.Name()) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if info.ModTime().Before(cutoff) {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return err
			}
			removed++
		}
		return nil
	})
	return removed, err
}
