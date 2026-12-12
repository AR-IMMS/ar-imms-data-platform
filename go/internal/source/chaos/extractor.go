package chaos

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/source"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// Extractor copies chaos-runner artifacts verbatim into L0 raw/source=chaos.
type Extractor struct{}

func NewExtractor() *Extractor { return &Extractor{} }

func (e *Extractor) Extract(ctx context.Context, store storage.Store, bundle *config.Bundle, req source.ExtractRequest) (source.ExtractResult, error) {
	if req.RunDir == "" {
		return source.ExtractResult{}, errors.New("chaos extract: RunDir is required")
	}
	l0Dir := storage.RawChaosDir(req.RunID)
	if _, committed, err := storage.IsCommitted(ctx, store, l0Dir, req.TaskID); err == nil && committed {
		return source.ExtractResult{ManifestDirs: []string{l0Dir}, PrimaryDir: l0Dir}, nil
	}

	required := []string{"run.json", "ground-truth.jsonl", "events.jsonl"}
	optional := []string{"inventory.yaml"}

	var outputs []storage.ArtifactRef
	for _, name := range required {
		srcPath := filepath.Join(req.RunDir, name)
		b, err := os.ReadFile(srcPath)
		if err != nil {
			return source.ExtractResult{}, fmt.Errorf("read required chaos file %s: %w", srcPath, err)
		}
		dst := l0Dir + "/" + name
		sha, err := store.WriteAtomic(ctx, dst, b)
		if err != nil {
			return source.ExtractResult{}, err
		}
		outputs = append(outputs, storage.ArtifactRef{Path: dst, SHA256: sha, SizeBytes: int64(len(b))})
	}
	for _, name := range optional {
		srcPath := filepath.Join(req.RunDir, name)
		b, err := os.ReadFile(srcPath)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return source.ExtractResult{}, err
		}
		dst := l0Dir + "/" + name
		sha, err := store.WriteAtomic(ctx, dst, b)
		if err != nil {
			return source.ExtractResult{}, err
		}
		outputs = append(outputs, storage.ArtifactRef{Path: dst, SHA256: sha, SizeBytes: int64(len(b))})
	}

	defHashes := map[string]string{}
	if bundle != nil {
		defHashes["bundle"] = bundle.BundleHash
	}
	if err := storage.WriteManifest(ctx, store, l0Dir, &storage.Manifest{
		TaskID:           req.TaskID,
		Stage:            task.StageExtract,
		Subtype:          task.SubtypeChaos,
		RunID:            req.RunID,
		ExperimentKey:    req.ExpKey.String(),
		Inputs:           []storage.ArtifactRef{},
		DefinitionHashes: defHashes,
		CodeVersion:      req.CodeVersion,
		Outputs:          outputs,
	}); err != nil {
		return source.ExtractResult{}, err
	}
	return source.ExtractResult{ManifestDirs: []string{l0Dir}, PrimaryDir: l0Dir}, nil
}
