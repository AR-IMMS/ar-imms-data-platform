package bus

import (
	"fmt"
	"strings"
)

// SubjectsOverlap reports whether two NATS subject patterns can match any common subject.
// Supports literal tokens, '*' (single token), and '>' (trailing one-or-more tokens).
func SubjectsOverlap(a, b string) bool {
	ta := strings.Split(strings.TrimSpace(a), ".")
	tb := strings.Split(strings.TrimSpace(b), ".")
	return tokensOverlap(ta, tb)
}

func tokensOverlap(a, b []string) bool {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		pa, pb := a[i], b[j]
		if pa == ">" || pb == ">" {
			// '>' matches >= 1 remaining tokens, so since both sides still have >= 1 token here, they overlap.
			return true
		}
		if pa != "*" && pb != "*" && pa != pb {
			return false
		}
		i++
		j++
	}
	return i == len(a) && j == len(b)
}

// ValidateDisjointSubjects verifies that no two filter subjects overlap on a WorkQueue stream.
func ValidateDisjointSubjects(filters []string) error {
	for i := 0; i < len(filters); i++ {
		if strings.TrimSpace(filters[i]) == "" {
			return fmt.Errorf("empty consumer filter subject at index %d", i)
		}
		for j := i + 1; j < len(filters); j++ {
			if SubjectsOverlap(filters[i], filters[j]) {
				return fmt.Errorf("WorkQueue consumer filter subjects overlap: %q and %q", filters[i], filters[j])
			}
		}
	}
	return nil
}
