package normalize

import (
	"fmt"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

type denylistYAML struct {
	Kind string `yaml:"kind"`
	Spec struct {
		Metrics struct {
			LabelMatchers []string `yaml:"label_matchers"`
		} `yaml:"metrics"`
		Logs struct {
			Services  []string `yaml:"services"`
			BodyRegex []string `yaml:"body_regex"`
		} `yaml:"logs"`
		Spans struct {
			Services  []string `yaml:"services"`
			NameRegex []string `yaml:"name_regex"`
		} `yaml:"spans"`
		Entities struct {
			ExcludeKinds []string `yaml:"exclude_kinds"`
			ExcludeNames []string `yaml:"exclude_names"`
		} `yaml:"entities"`
	} `yaml:"spec"`
}

type compiledLabelMatcher struct {
	key   string
	op    string // =, !=, =~, !~
	exact string
	regex *regexp.Regexp
}

// Denylist evaluates LeakageDenylist rules during ingestion normalization.
type Denylist struct {
	metricMatchers []compiledLabelMatcher
	logServices    map[string]bool
	logBodyRegex   []*regexp.Regexp
	spanServices   map[string]bool
	spanNameRegex  []*regexp.Regexp
	excludeKinds   map[string]bool
	excludeNames   map[string]bool
}

var matcherExprRe = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)(=~|=|!~|!=)"(.*)"$`)

// LoadDenylistFile parses a LeakageDenylist YAML file directly without external config dependencies.
func LoadDenylistFile(path string) (*Denylist, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read denylist %s: %w", path, err)
	}
	var doc denylistYAML
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse denylist %s: %w", path, err)
	}
	if doc.Kind != "" && doc.Kind != "LeakageDenylist" {
		return nil, fmt.Errorf("unexpected kind %q in %s (want LeakageDenylist)", doc.Kind, path)
	}
	return compileDenylistDoc(&doc)
}

func compileDenylistDoc(dl *denylistYAML) (*Denylist, error) {
	d := &Denylist{
		logServices:  make(map[string]bool),
		spanServices: make(map[string]bool),
		excludeKinds: make(map[string]bool),
		excludeNames: make(map[string]bool),
	}
	if dl == nil {
		return d, nil
	}
	for _, expr := range dl.Spec.Metrics.LabelMatchers {
		m := matcherExprRe.FindStringSubmatch(strings.TrimSpace(expr))
		if m == nil {
			return nil, fmt.Errorf("invalid metric label_matcher %q", expr)
		}
		cm := compiledLabelMatcher{key: m[1], op: m[2], exact: m[3]}
		if m[2] == "=~" || m[2] == "!~" {
			re, err := regexp.Compile("^(?:" + m[3] + ")$")
			if err != nil {
				return nil, fmt.Errorf("compile metric matcher %q: %w", expr, err)
			}
			cm.regex = re
		}
		d.metricMatchers = append(d.metricMatchers, cm)
	}
	for _, svc := range dl.Spec.Logs.Services {
		d.logServices[svc] = true
	}
	for _, pat := range dl.Spec.Logs.BodyRegex {
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, err
		}
		d.logBodyRegex = append(d.logBodyRegex, re)
	}
	for _, svc := range dl.Spec.Spans.Services {
		d.spanServices[svc] = true
	}
	for _, pat := range dl.Spec.Spans.NameRegex {
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, err
		}
		d.spanNameRegex = append(d.spanNameRegex, re)
	}
	for _, k := range dl.Spec.Entities.ExcludeKinds {
		d.excludeKinds[k] = true
	}
	for _, n := range dl.Spec.Entities.ExcludeNames {
		d.excludeNames[n] = true
	}
	return d, nil
}

// DropMetric reports whether a metric series should be filtered out from L1 metrics.
func (d *Denylist) DropMetric(labels map[string]string, entityKind, entityName string) bool {
	if d == nil {
		return false
	}
	if d.DropEntity(entityKind, entityName) {
		return true
	}
	for _, m := range d.metricMatchers {
		val, exists := labels[m.key]
		switch m.op {
		case "=":
			if exists && val == m.exact {
				return true
			}
		case "!=":
			if !exists || val != m.exact {
				return true
			}
		case "=~":
			if exists && m.regex.MatchString(val) {
				return true
			}
		case "!~":
			if !exists || !m.regex.MatchString(val) {
				return true
			}
		}
	}
	return false
}

// DropLog reports whether a log line should be filtered out from L1 logs.
func (d *Denylist) DropLog(service, body string) bool {
	if d == nil {
		return false
	}
	if d.logServices[service] || d.excludeNames[service] {
		return true
	}
	for _, re := range d.logBodyRegex {
		if re.MatchString(body) {
			return true
		}
	}
	return false
}

// DropSpan reports whether a span should be filtered out from L1 spans.
func (d *Denylist) DropSpan(service, peerService, name string) bool {
	if d == nil {
		return false
	}
	if d.spanServices[service] || d.excludeNames[service] || d.excludeNames[peerService] {
		return true
	}
	for _, re := range d.spanNameRegex {
		if re.MatchString(name) {
			return true
		}
	}
	return false
}

// DropEntity reports whether an entity kind or name is excluded by the denylist.
func (d *Denylist) DropEntity(kind, name string) bool {
	if d == nil {
		return false
	}
	return d.excludeKinds[kind] || d.excludeNames[name]
}
