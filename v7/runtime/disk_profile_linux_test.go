package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDiskProfileStatus(t *testing.T) {
	const model = "259:1 ctrl=auto model=linear\n259:0 ctrl=user model=linear"
	for _, tc := range []struct{ qos, model, want string }{
		{"259:1 enable=1 ctrl=user", model, "no io.cost QoS profile"},
		{"259:0 enable=0 ctrl=user", model, "io.cost disabled"},
		{"259:0 enable=1 ctrl=user", "259:0 ctrl=auto", "io.cost enabled without a device-specific user model"},
		{"259:0 enable=1 ctrl=auto", model, "io.cost enabled with a user model and automatic QoS"},
		{"259:0 enable=1 ctrl=user", model, "io.cost enabled with a user model and user QoS"},
	} {
		if got := diskProfileStatus("259:0", tc.qos, tc.model); got != tc.want {
			t.Errorf("status = %q, want %q", got, tc.want)
		}
	}
}

func TestWorkerDiskWeightWriteIsBestEffort(t *testing.T) {
	slice := t.TempDir()
	worker := filepath.Join(slice, workerLeaf)
	weight := filepath.Join(worker, "io.weight")
	// A directory at this path makes writes fail even when the tests run as root.
	if err := os.MkdirAll(weight, 0700); err != nil {
		t.Fatal(err)
	}
	setWorkerDiskWeight(slice, worker)
	job := filepath.Join(slice, "install")
	if err := os.Mkdir(job, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(job, "io.weight")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := setDiskWeight(job, 2); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "default 2" {
		t.Fatalf("job weight = %q, %v", got, err)
	}
}
