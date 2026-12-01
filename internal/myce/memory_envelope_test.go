package myce

import (
	"os"
	"path/filepath"
	"strings"
)

// #519: an accepted Linux cgroup peak times 2.5 used to strand Darwin
// despite its only local peak being constrained (and therefore no upper bound).

type envelopePeakFS struct {
	fakeMemoryFS
	oom bool
}

func (f envelopePeakFS) Mkdir(p string) error {
	if err := f.fakeMemoryFS.Mkdir(p); err != nil {
		return err
	}
	if strings.HasPrefix(filepath.Base(p), "attempt-") {
		if err := os.WriteFile(filepath.Join(p, "memory.peak"), []byte("2147483648"), 0600); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(p, "memory.stat"), []byte("anon 2147483648\nkernel 0\nshmem 0\n"), 0600); err != nil {
			return err
		}
		if f.oom {
			return os.WriteFile(filepath.Join(p, "memory.events"), []byte("oom 1\noom_kill 1\n"), 0600)
		}
	}
	return nil
}

// A previously accepted explicit-cap peak must stop seeding auto once a
// comparable explicit attempt fails at its ceiling.

// #303: the enforced parent charges file-backed memory too. Resident-only
// headroom reserved less than an already measured total, then accepted the
// ceiling-bound successor because its resident peak stayed near 80% of the cap.

// Real-shaped resident/total pairs replayed on CPU work. GPU work separately
// retains total-peak sizing until driver host-memory accounting is qualified.
