package planner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/nats-io/nats.go/jetstream"
)

// ExperimentState tracks per-experiment pipeline progress in KV dp_task_state.
type ExperimentState struct {
	RunID            string            `json:"run_id"`
	ExperimentKey    string            `json:"experiment_key"`
	WindowStart      time.Time         `json:"window_start"`
	WindowEnd        time.Time         `json:"window_end"`
	Completed        map[string]bool   `json:"completed"`
	ManifestDirs     map[string]string `json:"manifest_dirs"`
	LabelsEnqueued   bool              `json:"labels_enqueued"`
	AlignEnqueued    bool              `json:"align_enqueued"`
	EnrichEnqueued   bool              `json:"enrich_enqueued"`
	FeaturesEnqueued bool              `json:"features_enqueued"`
}

func stateKVKey(experimentKey string) string {
	return "exp." + storage.SanitizeToken(experimentKey)
}

// updateExperimentState performs an optimistic CAS read-modify-write loop on KV dp_task_state.
func updateExperimentState(
	ctx context.Context,
	kv jetstream.KeyValue,
	experimentKey string,
	mutate func(st *ExperimentState) (changed bool),
) (*ExperimentState, error) {
	key := stateKVKey(experimentKey)
	for attempt := 0; attempt < 16; attempt++ {
		var st ExperimentState
		var rev uint64
		exists := true

		entry, err := kv.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				exists = false
			} else {
				return nil, fmt.Errorf("kv get %s: %w", key, err)
			}
		} else {
			rev = entry.Revision()
			if uerr := json.Unmarshal(entry.Value(), &st); uerr != nil {
				return nil, fmt.Errorf("decode kv state %s: %w", key, uerr)
			}
		}

		if st.Completed == nil {
			st.Completed = make(map[string]bool)
		}
		if st.ManifestDirs == nil {
			st.ManifestDirs = make(map[string]string)
		}
		if st.ExperimentKey == "" {
			st.ExperimentKey = experimentKey
		}

		changed := mutate(&st)
		if !changed {
			return &st, nil
		}

		raw, err := json.Marshal(st)
		if err != nil {
			return nil, err
		}

		if !exists {
			_, err = kv.Create(ctx, key, raw)
			if err == nil {
				return &st, nil
			}
			// Another planner created it concurrently; retry with Get+Update.
			continue
		}

		if _, err = kv.Update(ctx, key, raw, rev); err == nil {
			return &st, nil
		}
		// Wrong revision due to concurrent planner update; retry.
	}
	return nil, fmt.Errorf("cas conflict limit exceeded for %s", experimentKey)
}
