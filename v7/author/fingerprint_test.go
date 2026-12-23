package author

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"mycelium/v7/contract"
)

// A consumer's resend of a keyed job imported from r6.77 is matched by
// r6.77's own as-submitted fingerprint. testdata/fingerprint/r677.json was
// recorded by running r6.77's submissionFingerprint over bodies.json (the
// golden wire specs, the Python client's extension-by-name bodies and an
// advanced-form body) through a go test -overlay of internal/myce. The cli-run
// entries are v7 `myce run --key` bodies; their values are the fingerprints a
// real r6.77 queue stored for the same command line (with --output, r6.77's
// run attached its output names as a stored file).
func TestLegacyFingerprintMatchesR677(t *testing.T) {
	var bodies []struct {
		Name string          `json:"name"`
		Body json.RawMessage `json:"body"`
	}
	var want map[string]string
	for path, v := range map[string]any{"testdata/fingerprint/bodies.json": &bodies, "testdata/fingerprint/r677.json": &want} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, v); err != nil {
			t.Fatal(err)
		}
	}
	for _, b := range bodies {
		dec := json.NewDecoder(bytes.NewReader(b.Body))
		dec.DisallowUnknownFields() // as the queue decodes a submit
		var s contract.Spec
		if err := dec.Decode(&s); err != nil {
			t.Fatalf("%s: %v", b.Name, err)
		}
		if err := s.FoldAdvanced(nil); err != nil {
			t.Fatalf("%s: fold: %v", b.Name, err)
		}
		if got := LegacyFingerprint(s); got != want[b.Name] {
			t.Errorf("%s: fingerprint %s, r6.77 %s", b.Name, got, want[b.Name])
		}
		s.JobPriority = "urgent"
		if got := LegacyFingerprint(s); got != want[b.Name] {
			t.Errorf("%s: priority changed the imported submission fingerprint", b.Name)
		}
	}
}
