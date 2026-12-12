package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// LoadBundle reads, schema-validates, and hashes all YAML definitions under definitionsDir.
func LoadBundle(definitionsDir, schemasDir string) (*Bundle, error) {
	reg, err := LoadSchemaRegistry(schemasDir)
	if err != nil {
		return nil, err
	}

	b := &Bundle{
		Sources:    make(map[string]SourceDefinition),
		Metrics:    make(map[string]MetricDefinition),
		LogStreams: make(map[string]LogStreamDefinition),
		Traces:     make(map[string]TraceQueryDefinition),
		Topology:   make(map[string]TopologyRules),
		Denylists:  make(map[string]LeakageDenylist),
		Features:   make(map[string]FeatureSet),
		Labels:     make(map[string]LabelSet),
		EvalSuites: make(map[string]EvaluationSuite),
		Hashes:     make(map[string]string),
		Short8:     make(map[string]string),
	}

	var files []string
	err = filepath.WalkDir(definitionsDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		ext := strings.ToLower(filepath.Ext(d.Name()))
		if ext == ".yaml" || ext == ".yml" {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk definitions %s: %w", definitionsDir, err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no YAML definition files found in %s", definitionsDir)
	}

	for _, file := range files {
		if err := loadFileIntoBundle(file, reg, b); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
	}

	if err := validateSemantic(b); err != nil {
		return nil, err
	}

	bundleHash, _, err := HashCanonical(b.Hashes)
	if err != nil {
		return nil, fmt.Errorf("hash bundle: %w", err)
	}
	b.BundleHash = bundleHash
	return b, nil
}

func loadFileIntoBundle(path string, reg *SchemaRegistry, b *Bundle) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	docIdx := 0
	for {
		var rawDoc map[string]any
		err := dec.Decode(&rawDoc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("doc[%d] yaml decode: %w", docIdx, err)
		}
		if len(rawDoc) == 0 {
			docIdx++
			continue
		}
		kind, _ := rawDoc["kind"].(string)
		if kind == "" {
			return fmt.Errorf("doc[%d] missing required 'kind'", docIdx)
		}
		if err := reg.ValidateRaw(kind, rawDoc); err != nil {
			return fmt.Errorf("doc[%d]: %w", docIdx, err)
		}

		// Re-marshal normalized JSON so typed struct decoding is strict and consistent.
		jsonBytes, err := json.Marshal(rawDoc)
		if err != nil {
			return fmt.Errorf("doc[%d] json marshal: %w", docIdx, err)
		}
		if err := addTypedDoc(kind, rawDoc, jsonBytes, b); err != nil {
			return fmt.Errorf("doc[%d]: %w", docIdx, err)
		}
		docIdx++
	}
	return nil
}

func addTypedDoc(kind string, rawDoc map[string]any, jsonBytes []byte, b *Bundle) error {
	switch kind {
	case "SourceDefinition":
		var d SourceDefinition
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Sources[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Sources[d.Metadata.ID] = d
			return nil
		})
	case "MetricDefinition":
		var d MetricDefinition
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Metrics[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Metrics[d.Metadata.ID] = d
			return nil
		})
	case "LogStreamDefinition":
		var d LogStreamDefinition
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.LogStreams[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.LogStreams[d.Metadata.ID] = d
			return nil
		})
	case "TraceQueryDefinition":
		var d TraceQueryDefinition
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Traces[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Traces[d.Metadata.ID] = d
			return nil
		})
	case "TopologyRules":
		var d TopologyRules
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Topology[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Topology[d.Metadata.ID] = d
			return nil
		})
	case "LeakageDenylist":
		var d LeakageDenylist
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Denylists[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Denylists[d.Metadata.ID] = d
			return nil
		})
	case "FeatureSet":
		var d FeatureSet
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Features[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Features[d.Metadata.ID] = d
			return nil
		})
	case "LabelSet":
		var d LabelSet
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.Labels[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.Labels[d.Metadata.ID] = d
			return nil
		})
	case "EvaluationSuite":
		var d EvaluationSuite
		if err := json.Unmarshal(jsonBytes, &d); err != nil {
			return err
		}
		return registerDoc(b, kind, d.Metadata.ID, rawDoc, func() error {
			if _, dup := b.EvalSuites[d.Metadata.ID]; dup {
				return fmt.Errorf("duplicate %s id %q", kind, d.Metadata.ID)
			}
			b.EvalSuites[d.Metadata.ID] = d
			return nil
		})
	default:
		return fmt.Errorf("unsupported kind %q", kind)
	}
}

func registerDoc(b *Bundle, kind, id string, doc any, storeFn func() error) error {
	if err := storeFn(); err != nil {
		return err
	}
	full, short8, err := HashCanonical(doc)
	if err != nil {
		return fmt.Errorf("hash %s/%s: %w", kind, id, err)
	}
	key := kind + "/" + id
	b.Hashes[key] = full
	b.Short8[key] = short8
	return nil
}
