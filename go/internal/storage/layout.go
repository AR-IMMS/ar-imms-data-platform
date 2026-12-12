package storage

import (
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

var safeSegmentRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// ExperimentKey uniquely identifies an experiment partition without unsafe slashes.
type ExperimentKey struct {
	RunID    string `json:"run_id"`
	Scenario string `json:"scenario"`
	Variant  string `json:"variant"`
	Repeat   int    `json:"repeat"`
}

// String returns the canonical slash-separated experiment_id string.
func (k ExperimentKey) String() string {
	return fmt.Sprintf("%s/%s/%s/r%d", k.RunID, k.Scenario, k.Variant, k.Repeat)
}

// PartitionPath returns the Hive-style partition directory:
// run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>.
func (k ExperimentKey) PartitionPath() string {
	return path.Join(
		"run_id="+k.RunID,
		"scenario="+k.Scenario,
		"variant="+k.Variant,
		fmt.Sprintf("repeat=%d", k.Repeat),
	)
}

// ParseExperimentID parses a chaos-runner experiment_id ("<run_id>/<scenario>/<variant>/r<N>").
func ParseExperimentID(experimentID string) (ExperimentKey, error) {
	parts := strings.Split(strings.TrimSpace(experimentID), "/")
	if len(parts) != 4 {
		return ExperimentKey{}, fmt.Errorf("invalid experiment_id %q: expected 4 slash-separated segments", experimentID)
	}
	for i := 0; i < 3; i++ {
		if !safeSegmentRe.MatchString(parts[i]) || parts[i] == "." || parts[i] == ".." {
			return ExperimentKey{}, fmt.Errorf("unsafe segment %q in experiment_id %q", parts[i], experimentID)
		}
	}
	repStr := strings.TrimPrefix(parts[3], "r")
	rep, err := strconv.Atoi(repStr)
	if err != nil || rep < 0 {
		return ExperimentKey{}, fmt.Errorf("invalid repeat segment %q in experiment_id %q", parts[3], experimentID)
	}
	return ExperimentKey{
		RunID:    parts[0],
		Scenario: parts[1],
		Variant:  parts[2],
		Repeat:   rep,
	}, nil
}

// SanitizeToken replaces characters unsafe for filenames or NATS KV keys.
func SanitizeToken(s string) string {
	return strings.NewReplacer("/", "_", ":", "_", " ", "_").Replace(s)
}

// RawChaosDir returns the L0 directory for raw chaos-runner run files.
func RawChaosDir(runID string) string {
	return path.Join("raw", "source=chaos", "run_id="+runID)
}

// RawMetricDir returns the L0 directory for a Prometheus metric snapshot.
func RawMetricDir(exp ExperimentKey, metricID, defHash8 string) string {
	return path.Join("raw", "source=prometheus", exp.PartitionPath(), fmt.Sprintf("def=%s@%s", metricID, defHash8))
}

// RawLogsDir returns the L0 directory for a Loki log stream snapshot.
func RawLogsDir(exp ExperimentKey, logID, defHash8 string) string {
	return path.Join("raw", "source=loki", exp.PartitionPath(), fmt.Sprintf("def=%s@%s", logID, defHash8))
}

// RawTracesDir returns the L0 directory for a Tempo traces snapshot.
func RawTracesDir(exp ExperimentKey, traceID, defHash8 string) string {
	return path.Join("raw", "source=tempo", exp.PartitionPath(), fmt.Sprintf("def=%s@%s", traceID, defHash8))
}

// NormalizedDir returns the L1 Parquet partition directory for a table and experiment.
func NormalizedDir(table string, exp ExperimentKey) string {
	return path.Join("normalized", "table="+table, exp.PartitionPath())
}

// NormalizedRunDir returns the L1 Parquet partition directory scoped at run level.
func NormalizedRunDir(table, runID string) string {
	return path.Join("normalized", "table="+table, "run_id="+runID)
}
