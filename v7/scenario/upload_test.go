package scenario

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
)

// The unchanged Python client streams a fresh input in one tus PATCH. The
// queue writes that body to disk as it arrives, so no request-body bound
// applies to it: an input one byte over the 64 MiB decoded-body limit
// uploads and verifies. MYCE_SCENARIO_UPLOAD_BYTES runs the same journey at
// another size, such as several GiB.
func TestPythonClientUploadsPastDecodedBodyLimit(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	size := int64(64<<20 + 1)
	if v := os.Getenv("MYCE_SCENARIO_UPLOAD_BYTES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			t.Fatalf("MYCE_SCENARIO_UPLOAD_BYTES=%q", v)
		}
		size = n
	}
	f := newFleet(t)
	src := filepath.Join(t.TempDir(), "input.bin")
	sum := writeInput(t, src, size)

	repo, _ := filepath.Abs("../..")
	script := `import json, sys
sys.path.insert(0, sys.argv[1])
from mycelium.client import Client
print(json.dumps(Client(sys.argv[2], sys.argv[3]).upload_file(sys.argv[4], project="proj")))`
	out, err := exec.Command("python3", "-I", "-c", script, filepath.Join(repo, "clients/python/src"), f.srv.URL, f.token, src).Output()
	if err != nil {
		var stderr []byte
		if e, ok := err.(*exec.ExitError); ok {
			stderr = e.Stderr
		}
		t.Fatalf("python upload of %d bytes: %v\n%s", size, err, stderr)
	}
	var ref struct {
		SHA256    string `json:"sha256"`
		SizeBytes int64  `json:"size_bytes"`
	}
	if err := json.Unmarshal(out, &ref); err != nil || ref.SHA256 != sum || ref.SizeBytes != size {
		t.Fatalf("python ref %s (%v), want %s/%d", out, err, sum, size)
	}
	// A blob exists only after the store verified every byte against its digest.
	req, _ := http.NewRequest(http.MethodHead, f.srv.URL+"/api/files/blobs/"+sum, nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength != size {
		t.Fatalf("stored blob: %d, %d bytes; want 200, %d", resp.StatusCode, resp.ContentLength, size)
	}
}

// writeInput writes size bytes that differ across the file without holding
// them in memory, and returns their SHA-256.
func writeInput(t *testing.T, path string, size int64) string {
	t.Helper()
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	h := sha256.New()
	block := make([]byte, 1<<20)
	for written := int64(0); written < size; {
		for i := range block {
			block[i] = byte(written>>20) ^ byte(i*31)
		}
		n := min(int64(len(block)), size-written)
		if _, err := io.MultiWriter(out, h).Write(block[:n]); err != nil {
			t.Fatal(err)
		}
		written += n
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}
