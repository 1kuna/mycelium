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

// FoldAdvanced applies the MY-54 advanced section to an authored spec, drops
// host lists that only steer placement, and notes deprecated fields on stderr,
// once per source. Both deprecations are accepted for one release.
func FoldAdvanced(source string, s *myce.Spec) error {
	var pin *myce.Pin
	if s.Advanced != nil {
		pin = s.Advanced.Pin
	}
	deprecated, err := s.FoldAdvanced()
	if err != nil {
		return err
	}
	notes := s.DropPlacementPreferences(pin)
	if len(deprecated) == 0 && len(notes) == 0 {
		return nil
	}
	if _, seen := advancedNoted.LoadOrStore(source, true); seen {
		return nil
	}
	if len(deprecated) > 0 {
		fmt.Fprintf(os.Stderr, "myce: %s: top-level %s is deprecated; move it under advanced: (accepted for one release, MY-54)\n", source, strings.Join(deprecated, ", "))
	}
	for _, note := range notes {
		fmt.Fprintf(os.Stderr, "myce: %s: %s\n", source, note)
	}
	return nil
}

func Digest(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
