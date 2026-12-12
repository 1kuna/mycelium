// Package files moves verified bytes: the queue's content-addressed store
// and its tus uploads, the client and worker transfer, the per-machine input
// cache and stager, output collection, the worker side of the checkpoint
// folder protocol, and the one disk sweep per machine (MY-58).
//
// Every byte that crosses a machine is named by its SHA-256 and size and is
// verified where it lands. Nothing here holds the queue lock: the queue calls
// Blobs.Stat before taking it, and this package calls the queue only through
// contract.Queue and contract.WorkerAPI.
package files

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func fail(operation, class, code string, err error) error {
	cause := contract.Cause{Operation: operation, Class: class, Code: code}
	if pressure := cause.Headroom(err); pressure != nil {
		cause = *pressure
	}
	return &contract.CauseError{Cause: cause, Err: err}
}

// CauseOf returns the typed cause of err, if it has one.
func CauseOf(err error) (contract.Cause, bool) {
	var e *contract.CauseError
	if errors.As(err, &e) {
		return e.Cause, true
	}
	return contract.Cause{}, false
}

// ErrIntegrity: bytes do not match their declared size and SHA-256.
var ErrIntegrity = errors.New("bytes do not match their declared size and SHA-256")

// validRef reports a well-formed identity: 64 lowercase hex digits and a
// non-negative size.
func validRef(ref contract.FileRef) bool {
	return validSHA(ref.SHA256) && ref.SizeBytes >= 0
}

func validSHA(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

// cleanName reports a clean relative slash path that stays inside its root:
// the only form a result, input or checkpoint name takes.
func cleanName(name string) bool {
	if name == "" || name == "." || strings.HasPrefix(name, "/") || strings.ContainsAny(name, "\\\x00\r\n:") {
		return false
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

// workerOwned names files the worker writes beside the job's own: they are
// never outputs.
func workerOwned(name string) bool {
	first, _, _ := strings.Cut(name, "/")
	return strings.HasPrefix(first, ".myce-")
}

// ---- Disk ---------------------------------------------------------------

const (
	gib = 1 << 30
	mib = 1 << 20
)

// Floor is the free space a volume keeps (MY-58): about 40 GiB, and on small
// volumes the checkpoint helper's max(min(40 GiB, total/4), total/100, 256 MiB),
// so a worker and the job's own helper agree on the same number.
func Floor(total uint64) uint64 {
	return max(min(40*gib, total/4), total/100, 256*mib)
}

// usage reads a volume's free and total bytes (what an unprivileged writer
// may use).
func usage(path string) (free, total uint64, err error) {
	return localfs.Usage(path)
}

// device names the volume even when a cache directory has yet to be created.
func device(path string) (uint64, error) {
	return localfs.Device(existing(path))
}

// existing returns the nearest existing ancestor of path.
func existing(path string) string {
	p := filepath.Clean(path)
	for {
		if _, err := os.Stat(p); err == nil || p == filepath.Dir(p) {
			return p
		}
		p = filepath.Dir(p)
	}
}

// treeBytes sums the regular files under path.
func treeBytes(path string) uint64 {
	var n uint64
	_ = filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			n += uint64(info.Size())
		}
		return nil
	})
	return n
}

// ---- Bytes ----------------------------------------------------------------

// writeAtomic writes data to path through a synced temporary file and a
// rename, then syncs the folder: a reader sees the old bytes or the new.
func writeAtomic(path string, data []byte) error {
	return writeAtomicAt(path, data, time.Time{}, 0600)
}

func writeAtomicAt(path string, data []byte, mtime time.Time, mode os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".myce-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if mode != 0600 {
		if err := tmp.Chmod(mode); err != nil {
			tmp.Close()
			return err
		}
	}
	if !mtime.IsZero() {
		if err := os.Chtimes(tmp.Name(), mtime, mtime); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return localfs.RenameDurable(tmp.Name(), path)
}

// hashFile returns the identity of the bytes at path.
func hashFile(path string) (contract.FileRef, error) {
	f, err := os.Open(path)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return hashReader(f)
}

// hashReader returns the identity of f's bytes from offset 0.
func hashReader(f io.ReaderAt) (contract.FileRef, error) {
	h := sha256.New()
	n, err := io.Copy(h, io.NewSectionReader(f, 0, math.MaxInt64))
	if err != nil {
		return contract.FileRef{}, err
	}
	return contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}, nil
}

// copyVerified copies src to dest through a temporary file, verifying the
// bytes against ref as they pass, and places dest only when they match.
func copyVerified(src io.Reader, dest string, ref contract.FileRef) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	return copyVerifiedFile(src, dest, ref)
}

// copyVerifiedFile requires an existing parent. In particular, a write to a
// shared store cannot recreate its directories on a bare mountpoint.
func copyVerifiedFile(src io.Reader, dest string, ref contract.FileRef) error {
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".myce-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), io.LimitReader(src, ref.SizeBytes))
	if err == nil && n == ref.SizeBytes {
		var extra [1]byte
		switch _, readErr := io.ReadFull(src, extra[:]); readErr {
		case nil:
			err = ErrIntegrity
		case io.EOF:
			err = tmp.Sync()
		default:
			err = readErr
		}
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return ErrIntegrity
	}
	return os.Rename(tmp.Name(), dest)
}

// randomName is a collision-free temporary name component.
func randomName() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func sizeText(n uint64) string { return fmt.Sprintf("%d bytes", n) }
