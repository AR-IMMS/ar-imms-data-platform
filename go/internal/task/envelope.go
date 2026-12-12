package task

import (
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

// Envelope is the small JSON message queued on DP_TASKS. Bulk data remains in Store.
type Envelope struct {
	TaskID           string                `json:"task_id"`
	Stage            string                `json:"stage"`
	Subtype          string                `json:"subtype,omitempty"`
	RunID            string                `json:"run_id"`
	ExperimentKey    string                `json:"experiment_key,omitempty"`
	Inputs           []storage.ArtifactRef `json:"inputs"`
	DefinitionHashes map[string]string     `json:"definition_hashes"`
	CodeVersion      string                `json:"code_version"`
	Params           map[string]any        `json:"params,omitempty"`
	NotBefore        *time.Time            `json:"not_before,omitempty"`
	CreatedAt        time.Time             `json:"created_at"`
}

// EventEnvelope is published to DP_EVENTS when a worker completes or fails a task.
type EventEnvelope struct {
	TaskID        string    `json:"task_id"`
	Stage         string    `json:"stage"`
	Subtype       string    `json:"subtype,omitempty"`
	Outcome       string    `json:"outcome"` // completed | failed
	RunID         string    `json:"run_id"`
	ExperimentKey string    `json:"experiment_key,omitempty"`
	ManifestDir   string    `json:"manifest_dir,omitempty"`
	Error         string    `json:"error,omitempty"`
	At            time.Time `json:"at"`
}

// RunReadyEvent is published to DP_RUNS when an experiment's ground-truth line is finalized.
type RunReadyEvent struct {
	RunID           string    `json:"run_id"`
	ExperimentKey   string    `json:"experiment_key"`
	ScenarioID      string    `json:"scenario_id"`
	Variant         string    `json:"variant"`
	RepeatIndex     int       `json:"repeat_index"`
	RunDir          string    `json:"run_dir"`
	WindowStart     time.Time `json:"window_start"`
	WindowEnd       time.Time `json:"window_end"`
	SettleAfter     time.Time `json:"settle_after"`
	SourceMode      string    `json:"source_mode,omitempty"` // "" (live) or "replay"
	FixtureDir      string    `json:"fixture_dir,omitempty"`
	TargetHosts     []string  `json:"target_hosts,omitempty"`
	ExperimentStatus string   `json:"experiment_status"`
}

// DLQRecord wraps an Envelope with failure context when max deliveries are exhausted.
type DLQRecord struct {
	Envelope   Envelope  `json:"envelope"`
	Error      string    `json:"error"`
	Deliveries uint64    `json:"deliveries"`
	FailedAt   time.Time `json:"failed_at"`
}
