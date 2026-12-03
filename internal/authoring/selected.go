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

// FoldAdvanced applies the MY-54 advanced section to an authored spec and
// notes deprecated fields on stderr, once per source. Deprecated fields are
// still sent unchanged.
func FoldAdvanced(source string, s *myce.Spec) error {
	var pin *myce.Pin
	exclusiveDevice := false
	if s.Advanced != nil {
		pin, exclusiveDevice = s.Advanced.Pin, s.Advanced.ExclusiveDevice
	}
	deprecated, err := s.FoldAdvanced()
	if err != nil {
		return err
	}
	notes := s.PlacementNotes(pin)
	if exclusiveDevice {
		notes = append(notes, "advanced.exclusive_device is deprecated; write advanced.exclusive: device (accepted for one release, single-path item 13).")
	}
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

var retiredInputsNoted sync.Map

// noteRetiredInputs reports the old input spellings once per source. They
// are accepted for one release (single-path item 6).
func noteRetiredInputs(source, file string, retired []string) {
	// file is shell-ready: a quoted path or a placeholder the author fills in.
	if len(retired) == 0 {
		return
	}
	if _, seen := retiredInputsNoted.LoadOrStore(source, true); !seen {
		fmt.Fprintf(os.Stderr, "myce: %s: input_spelling_retired: %s entries now go in inputs (accepted for one release); review, then rewrite in place with: myce adapter convert --inputs %s --apply\n", source, strings.Join(retired, " and "), file)
	}
}

func Digest(value any) string {
	b, _ := json.Marshal(value)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
