package authoring

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

// SelectedEntry is one adapter entry lowered for resolve and submission:
// the header's project applied, defaults filled and a native recipe built.
type SelectedEntry struct {
	myce.Spec
	Source      jobfiles.Source
	Check       []string
	MemoryClass string
	Native      *myce.Extension
}

var advancedNoted sync.Map

// FoldAdvanced applies the MY-54 advanced section to an authored spec
// and notes deprecated top-level placement on stderr, once per source.
// Top-level placement is accepted for one release.
func FoldAdvanced(source string, s *myce.Spec) error {
	deprecated, err := s.FoldAdvanced()
	if err != nil {
		return err
	}
	if len(deprecated) > 0 {
		if _, seen := advancedNoted.LoadOrStore(source, true); !seen {
			fmt.Fprintf(os.Stderr, "myce: %s: top-level %s is deprecated; move it under advanced: (accepted for one release, MY-54)\n", source, strings.Join(deprecated, ", "))
		}
	}
	return nil
}

func Digest(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func (p SelectedEntry) PlacementAdvisories() []string {
	var variants []myce.ExtensionVariant
	if p.Native != nil {
		variants = p.Native.Variants
	}
	return myce.PlacementAdvisories(p.Spec, p.RequirementReasons, variants...)
}
