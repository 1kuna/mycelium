package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDarwinRotationResumesItsRosterUpdate(t *testing.T) {
	old, fresh, peer := uint32(1<<30), uint32(1<<30+1), uint32(1<<30+2)
	pending := darwinRetiredAccount{UID: old, Replacement: fresh}
	for _, tc := range []struct {
		name   string
		roster []uint32
		index  int
		fail   bool
	}{
		{"reserved before roster swap", []uint32{peer, old}, 1, false},
		{"roster committed before ledger", []uint32{peer, fresh}, -1, false},
		{"replacement UID already in use", []uint32{old, fresh}, -1, true},
		{"slot independently removed", []uint32{peer}, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index, err := darwinRotationIndex(tc.roster, pending)
			if (err != nil) != tc.fail || index != tc.index {
				t.Fatalf("rotation index=%d err=%v", index, err)
			}
		})
	}
}

func TestDarwinRotationPersistsUnusableUIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retirements")
	old, fresh := uint32(1<<30), uint32(1<<30+1)
	ledger := darwinRotationLedger{Pending: &darwinRetiredAccount{UID: old, Replacement: fresh}, Next: fresh + 1}
	for _, state := range []string{"pending", "published"} {
		if state == "published" {
			ledger.Retired = append(ledger.Retired, *ledger.Pending)
			ledger.Pending = nil
		}
		data, err := json.Marshal(ledger)
		if err != nil {
			t.Fatal(err)
		}
		if err := commitDarwinPoolFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		reloaded, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(reloaded, &ledger); err != nil {
			t.Fatal(err)
		}
	}
	// Even without the high-water mark, no later allocation can use the
	// retired identity or the fresh identity already in the roster.
	ledger.Next = 0
	uid, err := ledger.allocate([]uint32{fresh})
	if err != nil || uid <= fresh {
		t.Fatalf("reserved UID came back into allocation: %d %v", uid, err)
	}
}

func TestDarwinRetirementBudget(t *testing.T) {
	ledger := darwinRotationLedger{Retired: []darwinRetiredAccount{{
		UID: 1 << 30, Residue: []darwinResidue{
			{Bytes: darwinRetirementBytes - 1024, Measured: true},
			{Measured: false},
		},
	}}}
	status := ledger.status()
	if status.Retired != 1 || status.KnownBytes != darwinRetirementBytes-1024 || status.Unmeasured != 1 {
		t.Fatalf("status lost measured or opaque data: %+v", status)
	}
	if why := ledger.reserve([]darwinResidue{{Bytes: 1024, Measured: true}}); why != "" {
		t.Fatalf("refused at the exact remaining allowance: %s", why)
	}
	if why := ledger.reserve([]darwinResidue{{Bytes: 1025, Measured: true}}); !strings.Contains(why, "1 GiB") {
		t.Fatalf("storage cap did not block rotation: %q", why)
	}
	ledger.Retired = make([]darwinRetiredAccount, darwinRetirementCount)
	if why := ledger.reserve([]darwinResidue{{Measured: false}}); !strings.Contains(why, "1,000") {
		t.Fatalf("retired-UID cap did not block unmeasurable storage: %q", why)
	}
}

func TestDarwinResetDoesNotLeaveUserFilesOrFollowLinks(t *testing.T) {
	root := t.TempDir()
	cache := filepath.Join(root, "T")
	fakeSystem := filepath.Join(cache, "com.apple.MTLCompilerService")
	if err := os.MkdirAll(fakeSystem, 0700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(root, "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(fakeSystem, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fakeSystem, "prior-job"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	left, err := resetDarwinAccountDir(cache, uint32(os.Getuid()))
	if err != nil || len(left) != 0 {
		t.Fatalf("an ordinary job-created directory was kept: %v, %v", left, err)
	}
	if _, err := os.Stat(fakeSystem); !os.IsNotExist(err) {
		t.Fatalf("ordinary job data survived reset: %v", err)
	}
	if got, err := os.ReadFile(outside); err != nil || string(got) != "outside" {
		t.Fatalf("reset followed a link beyond the per-user directory: %q %v", got, err)
	}
}
