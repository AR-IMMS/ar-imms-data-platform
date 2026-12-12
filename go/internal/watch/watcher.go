package watch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
)

// RunManifest mirrors the subset of chaos-runner's run.json needed by the watcher.
type RunManifest struct {
	RunID     string    `json:"run_id"`
	StartedAt time.Time `json:"started_at"`
}

// GroundTruthRecord mirrors the canonical line format in chaos-runner's ground-truth.jsonl.
type GroundTruthRecord struct {
	SchemaVersion    string           `json:"schema_version"`
	RunID            string           `json:"run_id"`
	ExperimentID     string           `json:"experiment_id"`
	ScenarioID       string           `json:"scenario_id"`
	Variant          string           `json:"variant"`
	RepeatIndex      int              `json:"repeat_index"`
	Mode             string           `json:"mode"`
	Seed             int64            `json:"seed"`
	FaultType        string           `json:"fault_type"`
	TargetHosts      []string         `json:"target_hosts"`
	RequestedAt      *time.Time       `json:"requested_at,omitempty"`
	InjectedAt       *time.Time       `json:"injected_at,omitempty"`
	EffectVerifiedAt *time.Time       `json:"effect_verified_at,omitempty"`
	RevertedAt       *time.Time       `json:"reverted_at,omitempty"`
	Phases           PhaseWindows     `json:"phases"`
	RootCauseEntity  *EntityRef       `json:"root_cause_entity"`
	AffectedEntities []EntityRef      `json:"affected_entities"`
	ExpectedSymptoms []string         `json:"expected_symptoms"`
	RemediableBy     []string         `json:"remediable_by"`
	Faults           []FaultRecord    `json:"faults"`
	Status           string           `json:"status"`
}

type PhaseWindows struct {
	Baseline *PhaseWindow `json:"baseline,omitempty"`
	Fault    *PhaseWindow `json:"fault,omitempty"`
	Recovery *PhaseWindow `json:"recovery,omitempty"`
}

type PhaseWindow struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

type EntityRef struct {
	Kind        string `json:"kind"`
	Service     string `json:"service,omitempty"`
	Host        string `json:"host"`
	Name        string `json:"name,omitempty"`
	ContainerID string `json:"container_id,omitempty"`
}

type FaultRecord struct {
	FaultID          string     `json:"fault_id"`
	FaultType        string     `json:"fault_type"`
	TargetHosts      []string   `json:"target_hosts"`
	RequestedAt      *time.Time `json:"requested_at,omitempty"`
	InjectedAt       *time.Time `json:"injected_at,omitempty"`
	EffectVerifiedAt *time.Time `json:"effect_verified_at,omitempty"`
	RevertedAt       *time.Time `json:"reverted_at,omitempty"`
	Status           string     `json:"status"`
}

// ScanResult contains ready experiment events and any retention warnings.
type ScanResult struct {
	Ready    []task.RunReadyEvent
	Warnings []string
}

// Watcher scans a chaos-runner runs/ directory for finalized ground-truth experiments.
type Watcher struct {
	runsDir           string
	settleDelay       time.Duration
	retentionWarnDays int
	padBefore         time.Duration
	padAfter          time.Duration
	now               func() time.Time
	seen              map[string]bool
}

// WatcherOption customizes Watcher timing and padding.
type WatcherOption func(*Watcher)

func WithNow(fn func() time.Time) WatcherOption {
	return func(w *Watcher) { w.now = fn }
}

func WithPadding(before, after time.Duration) WatcherOption {
	return func(w *Watcher) { w.padBefore = before; w.padAfter = after }
}

// NewWatcher creates a Watcher for chaos-runner's runs directory.
func NewWatcher(runsDir string, settleDelay time.Duration, retentionWarnDays int, opts ...WatcherOption) *Watcher {
	if retentionWarnDays <= 0 {
		retentionWarnDays = 5
	}
	w := &Watcher{
		runsDir:           runsDir,
		settleDelay:       settleDelay,
		retentionWarnDays: retentionWarnDays,
		padBefore:         30 * time.Second,
		padAfter:          30 * time.Second,
		now:               func() time.Time { return time.Now().UTC() },
		seen:              make(map[string]bool),
	}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Scan inspects runsDir once and returns newly ready experiments (plus retention warnings).
func (w *Watcher) Scan(_ context.Context) (ScanResult, error) {
	entries, err := os.ReadDir(w.runsDir)
	if err != nil {
		return ScanResult{}, fmt.Errorf("read runs dir %s: %w", w.runsDir, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })

	var res ScanResult
	now := w.now()
	warnAge := time.Duration(w.retentionWarnDays) * 24 * time.Hour

	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		runDir := filepath.Join(w.runsDir, ent.Name())
		gtPath := filepath.Join(runDir, "ground-truth.jsonl")
		gtBytes, err := os.ReadFile(gtPath)
		if err != nil {
			// Run directory without ground-truth.jsonl yet is not ready.
			continue
		}

		// Optional run.json retention warning check.
		if rmBytes, rerr := os.ReadFile(filepath.Join(runDir, "run.json")); rerr == nil {
			var rm RunManifest
			if json.Unmarshal(rmBytes, &rm) == nil && !rm.StartedAt.IsZero() {
				if now.Sub(rm.StartedAt) > warnAge {
					res.Warnings = append(res.Warnings, fmt.Sprintf("run %s started %s (> %d days ago; approaching Loki retention)",
						ent.Name(), rm.StartedAt.UTC().Format(time.RFC3339), w.retentionWarnDays))
				}
			}
		}

		scanner := bufio.NewScanner(bytes.NewReader(gtBytes))
		for scanner.Scan() {
			line := bytes.TrimSpace(scanner.Bytes())
			if len(line) == 0 {
				continue
			}
			var rec GroundTruthRecord
			if err := json.Unmarshal(line, &rec); err != nil {
				// Partial/incomplete JSON line (e.g. mid-write) is ignored safely.
				continue
			}
			if rec.ExperimentID == "" || rec.RunID == "" {
				continue
			}
			if w.seen[rec.ExperimentID] {
				continue
			}

			exp, err := storage.ParseExperimentID(rec.ExperimentID)
			if err != nil {
				continue
			}

			winStart, winEnd := deriveWindow(rec)
			if winStart.IsZero() || winEnd.IsZero() {
				continue
			}
			w.seen[rec.ExperimentID] = true

			res.Ready = append(res.Ready, task.RunReadyEvent{
				RunID:            rec.RunID,
				ExperimentKey:    exp.String(),
				ScenarioID:       exp.Scenario,
				Variant:          exp.Variant,
				RepeatIndex:      exp.Repeat,
				RunDir:           runDir,
				WindowStart:      winStart.Add(-w.padBefore).UTC(),
				WindowEnd:        winEnd.Add(w.padAfter).UTC(),
				SettleAfter:      winEnd.Add(w.settleDelay).UTC(),
				TargetHosts:      rec.TargetHosts,
				ExperimentStatus: rec.Status,
			})
		}
	}
	return res, nil
}

func deriveWindow(rec GroundTruthRecord) (time.Time, time.Time) {
	var start, end time.Time
	if rec.Phases.Baseline != nil && !rec.Phases.Baseline.Start.IsZero() {
		start = rec.Phases.Baseline.Start
	} else if rec.Phases.Fault != nil && !rec.Phases.Fault.Start.IsZero() {
		start = rec.Phases.Fault.Start
	} else if rec.RequestedAt != nil {
		start = *rec.RequestedAt
	}

	if rec.Phases.Recovery != nil && !rec.Phases.Recovery.End.IsZero() {
		end = rec.Phases.Recovery.End
	} else if rec.Phases.Fault != nil && !rec.Phases.Fault.End.IsZero() {
		end = rec.Phases.Fault.End
	} else if rec.RevertedAt != nil {
		end = *rec.RevertedAt
	}
	return start, end
}
