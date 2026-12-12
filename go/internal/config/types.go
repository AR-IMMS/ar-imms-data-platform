package config

import "time"

const ExpectedAPIVersion = "dp.ar-imms/v1"

// Metadata identifies a declarative definition document.
type Metadata struct {
	ID      string `yaml:"id" json:"id"`
	Version int    `yaml:"version" json:"version"`
}

// RetryConfig controls backoff retries for transient source errors.
type RetryConfig struct {
	MaxAttempts int    `yaml:"max_attempts,omitempty" json:"max_attempts,omitempty"`
	BaseBackoff string `yaml:"base_backoff,omitempty" json:"base_backoff,omitempty"`
	MaxBackoff  string `yaml:"max_backoff,omitempty" json:"max_backoff,omitempty"`
}

// SourceDefinition configures an upstream telemetry or replay source.
type SourceDefinition struct {
	APIVersion string     `yaml:"apiVersion" json:"apiVersion"`
	Kind       string     `yaml:"kind" json:"kind"`
	Metadata   Metadata   `yaml:"metadata" json:"metadata"`
	Spec       SourceSpec `yaml:"spec" json:"spec"`
}

// SourceSpec holds source endpoints, rate limits, and extraction bounds.
type SourceSpec struct {
	Type              string       `yaml:"type" json:"type"`
	EndpointEnv       string       `yaml:"endpoint_env,omitempty" json:"endpoint_env,omitempty"`
	DefaultEndpoint   string       `yaml:"default_endpoint,omitempty" json:"default_endpoint,omitempty"`
	RateLimitRPS      float64      `yaml:"rate_limit_rps,omitempty" json:"rate_limit_rps,omitempty"`
	MaxConcurrency    int          `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
	RequestTimeout    string       `yaml:"request_timeout,omitempty" json:"request_timeout,omitempty"`
	MaxPointsPerChunk int          `yaml:"max_points_per_chunk,omitempty" json:"max_points_per_chunk,omitempty"`
	PageLimit         int          `yaml:"page_limit,omitempty" json:"page_limit,omitempty"`
	SettleDelay       string       `yaml:"settle_delay,omitempty" json:"settle_delay,omitempty"`
	RetentionWarnDays int          `yaml:"retention_warn_days,omitempty" json:"retention_warn_days,omitempty"`
	Retry             *RetryConfig `yaml:"retry,omitempty" json:"retry,omitempty"`
}

// ParsedSettleDelay returns the configured settle delay or the default 60s.
func (s SourceSpec) ParsedSettleDelay() time.Duration {
	if s.SettleDelay == "" {
		return 60 * time.Second
	}
	d, err := time.ParseDuration(s.SettleDelay)
	if err != nil {
		return 60 * time.Second
	}
	return d
}

// EntityBinding maps source labels to a canonical entity kind and key fields.
type EntityBinding struct {
	Kind string            `yaml:"kind" json:"kind"`
	Key  map[string]string `yaml:"key" json:"key"`
}

// AppliesTo restricts a metric definition to matching OS or host tags.
type AppliesTo struct {
	OS      []string `yaml:"os,omitempty" json:"os,omitempty"`
	TagsAny []string `yaml:"tags_any,omitempty" json:"tags_any,omitempty"`
}

// FillPolicy configures optional forward-filling for gauges during alignment.
type FillPolicy struct {
	Method   string `yaml:"method" json:"method"`
	MaxSteps int    `yaml:"max_steps,omitempty" json:"max_steps,omitempty"`
}

// MetricDefinition declares a single Prometheus query and its alignment semantics.
type MetricDefinition struct {
	APIVersion string     `yaml:"apiVersion" json:"apiVersion"`
	Kind       string     `yaml:"kind" json:"kind"`
	Metadata   Metadata   `yaml:"metadata" json:"metadata"`
	Spec       MetricSpec `yaml:"spec" json:"spec"`
}

// MetricSpec describes a declarative metric extraction and alignment policy.
type MetricSpec struct {
	Source      string        `yaml:"source" json:"source"`
	Entity      EntityBinding `yaml:"entity" json:"entity"`
	Unit        string        `yaml:"unit" json:"unit"`
	Query       string        `yaml:"query" json:"query"`
	AppliesTo   *AppliesTo    `yaml:"applies_to,omitempty" json:"applies_to,omitempty"`
	Required    bool          `yaml:"required" json:"required"`
	Aggregation string        `yaml:"aggregation" json:"aggregation"`
	Fill        *FillPolicy   `yaml:"fill,omitempty" json:"fill,omitempty"`
}

// LogStreamDefinition configures Loki log extraction and Drain3 templating rules.
type LogStreamDefinition struct {
	APIVersion string        `yaml:"apiVersion" json:"apiVersion"`
	Kind       string        `yaml:"kind" json:"kind"`
	Metadata   Metadata      `yaml:"metadata" json:"metadata"`
	Spec       LogStreamSpec `yaml:"spec" json:"spec"`
}

// LogStreamSpec specifies selector, field parsing, and template ID rules.
type LogStreamSpec struct {
	Source    string           `yaml:"source" json:"source"`
	Selector  string           `yaml:"selector" json:"selector"`
	Entity    EntityBinding    `yaml:"entity" json:"entity"`
	Parse     LogParseSpec     `yaml:"parse" json:"parse"`
	Templates LogTemplatesSpec `yaml:"templates" json:"templates"`
}

// LogParseSpec defines how log lines are parsed during normalization/enrichment.
type LogParseSpec struct {
	Format string            `yaml:"format" json:"format"`
	Fields map[string]string `yaml:"fields" json:"fields"`
}

// LogTemplatesSpec defines Drain3 log clustering parameters.
type LogTemplatesSpec struct {
	Miner      string  `yaml:"miner" json:"miner"`
	IDStrategy string  `yaml:"id_strategy" json:"id_strategy"`
	SimTh      float64 `yaml:"sim_th,omitempty" json:"sim_th,omitempty"`
	Depth      int     `yaml:"depth,omitempty" json:"depth,omitempty"`
}

// TraceQueryDefinition configures Tempo trace search and deterministic sampling.
type TraceQueryDefinition struct {
	APIVersion string         `yaml:"apiVersion" json:"apiVersion"`
	Kind       string         `yaml:"kind" json:"kind"`
	Metadata   Metadata       `yaml:"metadata" json:"metadata"`
	Spec       TraceQuerySpec `yaml:"spec" json:"spec"`
}

// TraceQuerySpec specifies target services and trace sampling bounds.
type TraceQuerySpec struct {
	Source   string           `yaml:"source" json:"source"`
	Services []string         `yaml:"services" json:"services"`
	Sampling TraceSamplingCfg `yaml:"sampling" json:"sampling"`
}

// TraceSamplingCfg defines deterministic trace sampling bounds.
type TraceSamplingCfg struct {
	Strategy  string `yaml:"strategy" json:"strategy"`
	MaxTraces int    `yaml:"max_traces" json:"max_traces"`
}

// TopologyRules defines entity ID formatting, label keys, and aliases.
type TopologyRules struct {
	APIVersion string       `yaml:"apiVersion" json:"apiVersion"`
	Kind       string       `yaml:"kind" json:"kind"`
	Metadata   Metadata     `yaml:"metadata" json:"metadata"`
	Spec       TopologySpec `yaml:"spec" json:"spec"`
}

// TopologySpec holds label mapping and alias rules.
type TopologySpec struct {
	EntityIDTemplates    map[string]string   `yaml:"entity_id_templates" json:"entity_id_templates"`
	LabelKeys            map[string][]string `yaml:"label_keys" json:"label_keys"`
	Aliases              TopologyAliases     `yaml:"aliases,omitempty" json:"aliases,omitempty"`
	DeriveCallsFromSpans bool                `yaml:"derive_calls_from_spans,omitempty" json:"derive_calls_from_spans,omitempty"`
}

// TopologyAliases maps inventory names to telemetry labels.
type TopologyAliases struct {
	Hosts      map[string]string `yaml:"hosts,omitempty" json:"hosts,omitempty"`
	Containers map[string]string `yaml:"containers,omitempty" json:"containers,omitempty"`
	Services   map[string]string `yaml:"services,omitempty" json:"services,omitempty"`
}

// LeakageDenylist defines chaos-tooling fingerprints dropped at L0 -> L1 normalization.
type LeakageDenylist struct {
	APIVersion string             `yaml:"apiVersion" json:"apiVersion"`
	Kind       string             `yaml:"kind" json:"kind"`
	Metadata   Metadata           `yaml:"metadata" json:"metadata"`
	Spec       LeakageDenylistSpec `yaml:"spec" json:"spec"`
}

// LeakageDenylistSpec holds per-signal exclusion matchers.
type LeakageDenylistSpec struct {
	Metrics  MetricDenylist `yaml:"metrics" json:"metrics"`
	Logs     LogDenylist    `yaml:"logs" json:"logs"`
	Spans    SpanDenylist   `yaml:"spans" json:"spans"`
	Entities EntityDenylist `yaml:"entities" json:"entities"`
}

// MetricDenylist matches PromQL label_matcher expressions to drop.
type MetricDenylist struct {
	LabelMatchers []string `yaml:"label_matchers,omitempty" json:"label_matchers,omitempty"`
}

// LogDenylist drops logs by service name or body regex.
type LogDenylist struct {
	BodyRegex []string `yaml:"body_regex,omitempty" json:"body_regex,omitempty"`
	Services  []string `yaml:"services,omitempty" json:"services,omitempty"`
}

// SpanDenylist drops spans by service name or span name regex.
type SpanDenylist struct {
	NameRegex []string `yaml:"name_regex,omitempty" json:"name_regex,omitempty"`
	Services  []string `yaml:"services,omitempty" json:"services,omitempty"`
}

// EntityDenylist drops specified entity kinds or names from feature topology.
type EntityDenylist struct {
	ExcludeKinds []string `yaml:"exclude_kinds,omitempty" json:"exclude_kinds,omitempty"`
	ExcludeNames []string `yaml:"exclude_names,omitempty" json:"exclude_names,omitempty"`
}

// FeatureSet configures declarative causal feature engineering (used in Phase 2).
type FeatureSet struct {
	APIVersion string         `yaml:"apiVersion" json:"apiVersion"`
	Kind       string         `yaml:"kind" json:"kind"`
	Metadata   Metadata       `yaml:"metadata" json:"metadata"`
	Spec       FeatureSetSpec `yaml:"spec" json:"spec"`
}

// FeatureSetSpec declares alignment step, causality, inputs, and transforms.
type FeatureSetSpec struct {
	Step       string              `yaml:"step" json:"step"`
	Causal     bool                `yaml:"causal" json:"causal"`
	Inputs     FeatureInputsSpec   `yaml:"inputs" json:"inputs"`
	Transforms []map[string]any    `yaml:"transforms" json:"transforms"`
	Plugins    []string            `yaml:"plugins,omitempty" json:"plugins,omitempty"`
}

// FeatureInputsSpec selects aligned tables/metrics for feature calculation.
type FeatureInputsSpec struct {
	Metrics   []string `yaml:"metrics,omitempty" json:"metrics,omitempty"`
	LogCounts bool     `yaml:"log_counts,omitempty" json:"log_counts,omitempty"`
	SpanRED   bool     `yaml:"span_red,omitempty" json:"span_red,omitempty"`
}

// LabelSet configures dual-window ground-truth labeling and status filtering.
type LabelSet struct {
	APIVersion string       `yaml:"apiVersion" json:"apiVersion"`
	Kind       string       `yaml:"kind" json:"kind"`
	Metadata   Metadata     `yaml:"metadata" json:"metadata"`
	Spec       LabelSetSpec `yaml:"spec" json:"spec"`
}

// LabelSetSpec defines status gates and primary/secondary anomaly windows.
type LabelSetSpec struct {
	IncludeStatus    []string            `yaml:"include_status" json:"include_status"`
	ReportOnlyStatus []string            `yaml:"report_only_status" json:"report_only_status"`
	ExcludeStatus    []string            `yaml:"exclude_status" json:"exclude_status"`
	AnomalyWindow    LabelWindowSpec     `yaml:"anomaly_window" json:"anomaly_window"`
	Variants         []LabelVariantSpec  `yaml:"variants,omitempty" json:"variants,omitempty"`
	RCATarget        string              `yaml:"rca_target" json:"rca_target"`
	FaultClass       map[string]string   `yaml:"fault_class,omitempty" json:"fault_class,omitempty"`
}

// LabelWindowSpec defines start/end timestamps and optional tail extension.
type LabelWindowSpec struct {
	Start string `yaml:"start" json:"start"`
	End   string `yaml:"end" json:"end"`
	Tail  string `yaml:"tail,omitempty" json:"tail,omitempty"`
}

// LabelVariantSpec defines a named secondary label window.
type LabelVariantSpec struct {
	Name  string `yaml:"name" json:"name"`
	Start string `yaml:"start" json:"start"`
	End   string `yaml:"end" json:"end"`
	Tail  string `yaml:"tail,omitempty" json:"tail,omitempty"`
}

// EvaluationSuite defines AD/RCA benchmark models and slice keys.
type EvaluationSuite struct {
	APIVersion string              `yaml:"apiVersion" json:"apiVersion"`
	Kind       string              `yaml:"kind" json:"kind"`
	Metadata   Metadata            `yaml:"metadata" json:"metadata"`
	Spec       EvaluationSuiteSpec `yaml:"spec" json:"spec"`
}

// EvaluationSuiteSpec configures detectors, rankers, and report slices.
type EvaluationSuiteSpec struct {
	Detectors  []string `yaml:"detectors" json:"detectors"`
	RCARankers []string `yaml:"rca_rankers" json:"rca_rankers"`
	KValues    []int    `yaml:"k_values" json:"k_values"`
	Slices     []string `yaml:"slices" json:"slices"`
}

// Bundle holds all validated declarative definitions and their deterministic hashes.
type Bundle struct {
	Sources    map[string]SourceDefinition
	Metrics    map[string]MetricDefinition
	LogStreams map[string]LogStreamDefinition
	Traces     map[string]TraceQueryDefinition
	Topology   map[string]TopologyRules
	Denylists  map[string]LeakageDenylist
	Features   map[string]FeatureSet
	Labels     map[string]LabelSet
	EvalSuites map[string]EvaluationSuite

	Hashes     map[string]string // key: "<Kind>/<id>" -> full sha256 hex
	Short8     map[string]string // key: "<Kind>/<id>" -> first 8 hex chars
	BundleHash string
}
