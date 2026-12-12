package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
)

const ManifestFilename = "_MANIFEST.json"

// Manifest acts as the atomic commit marker for every finished partition directory.
type Manifest struct {
	SchemaVersion    string            `json:"schema_version"`
	TaskID           string            `json:"task_id"`
	Stage            string            `json:"stage"`
	Subtype          string            `json:"subtype,omitempty"`
	RunID            string            `json:"run_id"`
	ExperimentKey    string            `json:"experiment_key,omitempty"`
	Inputs           []ArtifactRef     `json:"inputs"`
	DefinitionHashes map[string]string `json:"definition_hashes"`
	CodeVersion      string            `json:"code_version"`
	RowCounts        map[string]int64  `json:"row_counts,omitempty"`
	Outputs          []ArtifactRef     `json:"outputs"`
	CompletedAt      time.Time         `json:"completed_at"`
	ContentHash      string            `json:"content_hash"`
}

// ComputeContentHash calculates the deterministic hash of m excluding CompletedAt and ContentHash.
func (m Manifest) ComputeContentHash() (string, error) {
	clone := m
	clone.CompletedAt = time.Time{}
	clone.ContentHash = ""
	if clone.Inputs == nil {
		clone.Inputs = []ArtifactRef{}
	} else {
		sorted := append([]ArtifactRef(nil), clone.Inputs...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
		clone.Inputs = sorted
	}
	if clone.Outputs == nil {
		clone.Outputs = []ArtifactRef{}
	} else {
		sorted := append([]ArtifactRef(nil), clone.Outputs...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })
		clone.Outputs = sorted
	}
	if clone.DefinitionHashes == nil {
		clone.DefinitionHashes = map[string]string{}
	}
	full, _, err := config.HashCanonical(clone)
	return full, err
}

// WriteManifest finalizes a partition directory by computing ContentHash and writing _MANIFEST.json atomically.
func WriteManifest(ctx context.Context, store Store, dir string, m *Manifest) error {
	if m.SchemaVersion == "" {
		m.SchemaVersion = "1.0"
	}
	if m.CompletedAt.IsZero() {
		m.CompletedAt = time.Now().UTC()
	} else {
		m.CompletedAt = m.CompletedAt.UTC()
	}
	if m.Inputs == nil {
		m.Inputs = []ArtifactRef{}
	}
	if m.Outputs == nil {
		m.Outputs = []ArtifactRef{}
	}
	if m.DefinitionHashes == nil {
		m.DefinitionHashes = map[string]string{}
	}
	ch, err := m.ComputeContentHash()
	if err != nil {
		return fmt.Errorf("compute manifest content_hash: %w", err)
	}
	m.ContentHash = ch

	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal manifest: %w", err)
	}
	raw = append(raw, '\n')
	_, err = store.WriteAtomic(ctx, path.Join(dir, ManifestFilename), raw)
	return err
}

// ReadManifest loads and verifies _MANIFEST.json from dir.
func ReadManifest(ctx context.Context, store Store, dir string) (*Manifest, error) {
	raw, err := store.Read(ctx, path.Join(dir, ManifestFilename))
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("decode manifest in %s: %w", dir, err)
	}
	expected, err := m.ComputeContentHash()
	if err != nil {
		return nil, err
	}
	if m.ContentHash != expected {
		return nil, fmt.Errorf("corrupt manifest in %s: content_hash %s != %s", dir, m.ContentHash, expected)
	}
	return &m, nil
}

// IsCommitted checks if dir has a valid _MANIFEST.json whose outputs exist (and matches expectedTaskID if non-empty).
func IsCommitted(ctx context.Context, store Store, dir, expectedTaskID string) (*Manifest, bool, error) {
	m, err := ReadManifest(ctx, store, dir)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if expectedTaskID != "" && m.TaskID != expectedTaskID {
		return m, false, nil
	}
	for _, out := range m.Outputs {
		ok, err := store.Exists(ctx, out.Path)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
	}
	return m, true, nil
}
