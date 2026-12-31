package files

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpenStoreReclaimsAbandonedUploadFiles(t *testing.T) {
	root := t.TempDir()
	s, err := OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	abandoned := s.uploadPath(refOf([]byte("interrupted upload")).SHA256)
	stateTemp := filepath.Join(root, "uploads", ".myce-123456.tmp")
	resumable := refOf([]byte("resumable upload"))
	if err := s.writeUpload(uploadState{SHA256: resumable.SHA256, Size: resumable.SizeBytes}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.uploadPath(resumable.SHA256), nil, 0600); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(root, "uploads", "unrelated")
	for _, path := range []string{abandoned, stateTemp, unrelated} {
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}

	s, err = OpenStore(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{abandoned, stateTemp} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("abandoned upload file %s was not removed: %v", filepath.Base(path), err)
		}
	}
	if _, err := s.readUpload(resumable.SHA256); err != nil {
		t.Fatalf("resumable upload state was lost: %v", err)
	}
	for _, path := range []string{s.uploadPath(resumable.SHA256), unrelated} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("kept file %s: %v", filepath.Base(path), err)
		}
	}
}
