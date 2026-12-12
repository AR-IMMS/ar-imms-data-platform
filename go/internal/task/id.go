package task

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
)

// ComputeTaskID computes a deterministic 24-hex task ID from stage, inputs, definition hashes, code version, and params.
// Ordering of inputs and map keys does not affect the resulting ID.
func ComputeTaskID(
	stage, subtype string,
	inputs []storage.ArtifactRef,
	defHashes map[string]string,
	codeVersion string,
	params map[string]any,
) (string, error) {
	sortedInputs := append([]storage.ArtifactRef(nil), inputs...)
	sort.Slice(sortedInputs, func(i, j int) bool {
		if sortedInputs[i].Path != sortedInputs[j].Path {
			return sortedInputs[i].Path < sortedInputs[j].Path
		}
		return sortedInputs[i].SHA256 < sortedInputs[j].SHA256
	})
	if defHashes == nil {
		defHashes = map[string]string{}
	}
	if params == nil {
		params = map[string]any{}
	}

	payload := map[string]any{
		"stage":             stage,
		"subtype":           subtype,
		"inputs":            sortedInputs,
		"definition_hashes": defHashes,
		"code_version":      codeVersion,
		"params":            params,
	}
	canon, err := config.CanonicalJSON(payload)
	if err != nil {
		return "", fmt.Errorf("canonicalize task id payload: %w", err)
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:])[:24], nil
}
