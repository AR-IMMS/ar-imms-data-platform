package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var kindToSchemaFile = map[string]string{
	"SourceDefinition":     "source.schema.json",
	"MetricDefinition":     "metric.schema.json",
	"LogStreamDefinition":  "log-stream.schema.json",
	"TraceQueryDefinition": "trace-query.schema.json",
	"TopologyRules":        "topology.schema.json",
	"LeakageDenylist":      "leakage-denylist.schema.json",
	"FeatureSet":           "feature-set.schema.json",
	"LabelSet":             "label-set.schema.json",
	"EvaluationSuite":      "evaluation-suite.schema.json",
}

// SchemaRegistry holds compiled JSON Schemas keyed by definition kind.
type SchemaRegistry struct {
	schemas map[string]*jsonschema.Schema
}

// LoadSchemaRegistry compiles all definition JSON Schemas from schemasDir.
func LoadSchemaRegistry(schemasDir string) (*SchemaRegistry, error) {
	reg := &SchemaRegistry{schemas: make(map[string]*jsonschema.Schema, len(kindToSchemaFile))}
	for kind, filename := range kindToSchemaFile {
		fullPath := filepath.Join(schemasDir, filename)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return nil, fmt.Errorf("read schema %s: %w", fullPath, err)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("parse schema %s: %w", fullPath, err)
		}
		c := jsonschema.NewCompiler()
		uri := "schema://" + filename
		if err := c.AddResource(uri, doc); err != nil {
			return nil, fmt.Errorf("add schema resource %s: %w", fullPath, err)
		}
		sch, err := c.Compile(uri)
		if err != nil {
			return nil, fmt.Errorf("compile schema %s: %w", fullPath, err)
		}
		reg.schemas[kind] = sch
	}
	return reg, nil
}

// ValidateRaw validates an untyped YAML/JSON document map against the schema for kind.
func (r *SchemaRegistry) ValidateRaw(kind string, doc any) error {
	sch, ok := r.schemas[kind]
	if !ok {
		return fmt.Errorf("unsupported definition kind %q", kind)
	}
	// Normalize via JSON round-trip so map[any]any or yaml numeric types conform to JSON Schema expectations.
	b, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("marshal document for schema validation: %w", err)
	}
	parsed, err := jsonschema.UnmarshalJSON(bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("decode normalized json for schema validation: %w", err)
	}
	if err := sch.Validate(parsed); err != nil {
		return fmt.Errorf("schema validation failed for kind %s: %w", kind, err)
	}
	return nil
}

func validateSemantic(b *Bundle) error {
	for id, src := range b.Sources {
		if src.Spec.RequestTimeout != "" {
			if _, err := time.ParseDuration(src.Spec.RequestTimeout); err != nil {
				return fmt.Errorf("source %q invalid request_timeout: %w", id, err)
			}
		}
		if src.Spec.SettleDelay != "" {
			if _, err := time.ParseDuration(src.Spec.SettleDelay); err != nil {
				return fmt.Errorf("source %q invalid settle_delay: %w", id, err)
			}
		}
		if src.Spec.Retry != nil {
			if src.Spec.Retry.BaseBackoff != "" {
				if _, err := time.ParseDuration(src.Spec.Retry.BaseBackoff); err != nil {
					return fmt.Errorf("source %q invalid base_backoff: %w", id, err)
				}
			}
			if src.Spec.Retry.MaxBackoff != "" {
				if _, err := time.ParseDuration(src.Spec.Retry.MaxBackoff); err != nil {
					return fmt.Errorf("source %q invalid max_backoff: %w", id, err)
				}
			}
		}
	}

	for id, m := range b.Metrics {
		if _, ok := b.Sources[m.Spec.Source]; !ok {
			return fmt.Errorf("metric %q references unknown source %q", id, m.Spec.Source)
		}
		if strings.TrimSpace(m.Spec.Query) == "" {
			return fmt.Errorf("metric %q has empty query", id)
		}
	}

	for id, ls := range b.LogStreams {
		if _, ok := b.Sources[ls.Spec.Source]; !ok {
			return fmt.Errorf("log stream %q references unknown source %q", id, ls.Spec.Source)
		}
		if ls.Spec.Templates.IDStrategy != "sha256_12" {
			return fmt.Errorf("log stream %q must use id_strategy sha256_12", id)
		}
	}

	for id, tq := range b.Traces {
		if _, ok := b.Sources[tq.Spec.Source]; !ok {
			return fmt.Errorf("trace query %q references unknown source %q", id, tq.Spec.Source)
		}
	}

	for id, dl := range b.Denylists {
		for _, expr := range dl.Spec.Metrics.LabelMatchers {
			if err := validateLabelMatcher(expr); err != nil {
				return fmt.Errorf("denylist %q invalid metric matcher %q: %w", id, expr, err)
			}
		}
		for _, pat := range dl.Spec.Logs.BodyRegex {
			if _, err := regexp.Compile(pat); err != nil {
				return fmt.Errorf("denylist %q invalid log body_regex %q: %w", id, pat, err)
			}
		}
		for _, pat := range dl.Spec.Spans.NameRegex {
			if _, err := regexp.Compile(pat); err != nil {
				return fmt.Errorf("denylist %q invalid span name_regex %q: %w", id, pat, err)
			}
		}
	}

	for id, fs := range b.Features {
		if !fs.Spec.Causal {
			return fmt.Errorf("feature set %q must enforce causal: true", id)
		}
		if _, err := time.ParseDuration(fs.Spec.Step); err != nil {
			return fmt.Errorf("feature set %q invalid step %q: %w", id, fs.Spec.Step, err)
		}
	}

	for id, ls := range b.Labels {
		for _, v := range ls.Spec.Variants {
			if v.Tail != "" {
				if _, err := time.ParseDuration(v.Tail); err != nil {
					return fmt.Errorf("label set %q variant %q invalid tail %q: %w", id, v.Name, v.Tail, err)
				}
			}
		}
	}

	return nil
}

var matcherRe = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)(=~|=|!~|!=)"(.*)"$`)

func validateLabelMatcher(expr string) error {
	m := matcherRe.FindStringSubmatch(strings.TrimSpace(expr))
	if m == nil {
		return fmt.Errorf("expected key<op>\"value\" where op is =, !=, =~, or !~")
	}
	if m[2] == "=~" || m[2] == "!~" {
		if _, err := regexp.Compile("^(?:" + m[3] + ")$"); err != nil {
			return fmt.Errorf("invalid regex: %w", err)
		}
	}
	return nil
}
