package author

import "testing"

func TestDecodeBatchRequiresYAMLDocument(t *testing.T) {
	for _, data := range []string{"", "# job configuration\n"} {
		if _, err := decodeBatch([]byte(data), "job.yaml"); err != errOneDocument {
			t.Errorf("decodeBatch(%q): got %v, want %v", data, err, errOneDocument)
		}
	}
}
