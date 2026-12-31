package runtime

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const (
	scratchInterval = 5 * time.Second
	scratchScanTime = 80 * time.Millisecond
	scratchEntries  = 32768
)

// The supervisor owns sampling so a worker restart does not reset the peak.
// Its final scan precedes disposal of the writable overlay layers.
func observeScratch(p *plan) func() *contract.ScratchPeak {
	if p.PrivateData || p.Policy.IsolatedBuild || p.Dirs.Root == "" {
		return func() *contract.ScratchPeak { return nil }
	}
	stop, result := make(chan struct{}), make(chan contract.ScratchPeak, 1)
	go func() {
		ticker := time.NewTicker(scratchInterval)
		defer ticker.Stop()
		var peak contract.ScratchPeak
		sample := func() {
			now := scanScratch(p, scratchEntries, time.Now().Add(scratchScanTime))
			peak.Bytes = max(peak.Bytes, now.Bytes)
			peak.Inodes = max(peak.Inodes, now.Inodes)
			peak.Samples += now.Samples
			peak.Partial = peak.Partial || now.Partial
		}
		for {
			select {
			case <-ticker.C:
				sample()
			case <-stop:
				sample()
				result <- peak
				return
			}
		}
	}()
	return sync.OnceValue(func() *contract.ScratchPeak {
		close(stop)
		peak := <-result
		if peak.Samples == 0 {
			return nil
		}
		return &peak
	})
}

func scratchRoots(p *plan) []string {
	roots := []string{p.Dirs.Work, p.Dirs.Tmp}
	if !p.PreserveScratch {
		roots = append(roots, p.Dirs.Scratch)
	}
	for _, view := range p.VolatileOverlays {
		if !view.MemoryUpper {
			roots = append(roots, filepath.Join(view.Root, "upper"))
		}
	}
	slices.Sort(roots)
	return slices.Compact(roots)
}

type scratchScan struct {
	peak     contract.ScratchPeak
	deadline time.Time
	left     int
	linked   map[[2]uint64]struct{}
}

const scratchDirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_NOATIME | unix.O_CLOEXEC

func scanScratch(p *plan, entries int, deadline time.Time) contract.ScratchPeak {
	s := scratchScan{deadline: deadline, left: entries, linked: make(map[[2]uint64]struct{})}
	root, err := unix.Open(p.Dirs.Root, scratchDirFlags, 0)
	if err != nil {
		return s.peak
	}
	defer unix.Close(root)
	s.peak.Samples = 1
	for _, dir := range scratchRoots(p) {
		if dir == "" || dir == p.Dirs.Root || !within(p.Dirs.Root, dir) {
			continue
		}
		rel, err := filepath.Rel(p.Dirs.Root, dir)
		if err != nil || !s.room() {
			s.peak.Partial = true
			continue
		}
		s.walk(root, rel, dir == p.Dirs.Scratch, 0)
	}
	return s.peak
}

func (s *scratchScan) room() bool {
	return s.left > 0 && time.Now().Before(s.deadline)
}

func (s *scratchScan) walk(parent int, name string, workerScratch bool, depth int) {
	if depth > 48 || !s.room() {
		s.peak.Partial = true
		return
	}
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{
		Flags: scratchDirFlags, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		s.peak.Partial = true
		return
	}
	dir := os.NewFile(uintptr(fd), name)
	defer dir.Close()
	for s.room() {
		names, err := dir.Readdirnames(min(128, s.left))
		for _, name := range names {
			if !s.room() {
				s.peak.Partial = true
				return
			}
			s.left--
			if workerScratch && (name == "environment" || name == "environment-views") {
				continue
			}
			var st unix.Stat_t
			if err := unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW|unix.AT_NO_AUTOMOUNT); err != nil {
				s.peak.Partial = true
				continue
			}
			if st.Mode&unix.S_IFMT == unix.S_IFDIR {
				s.walk(fd, name, false, depth+1)
			} else if st.Nlink > 1 {
				key := [2]uint64{uint64(st.Dev), st.Ino}
				if _, counted := s.linked[key]; counted {
					continue
				}
				s.linked[key] = struct{}{}
			}
			s.peak.Inodes++
			s.peak.Bytes += uint64(max(0, st.Blocks)) * 512
		}
		if err != nil {
			s.peak.Partial = s.peak.Partial || !errors.Is(err, io.EOF)
			return
		}
	}
	s.peak.Partial = true
}
