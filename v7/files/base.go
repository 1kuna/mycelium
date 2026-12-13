package files

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// A route lists every essential failure domain, using the same namespace
// for gateways, physical hosts and guests. Unknown ancestry cannot prove
// independence. Two routes through one appliance are still one copy.
type baseRoute struct {
	host, pool string
	backing    []string
}

func (r baseRoute) independent(other baseRoute) bool {
	if len(r.backing) == 0 || len(other.backing) == 0 {
		return false
	}
	for _, id := range append(slices.Clone(r.backing), r.host, r.pool) {
		if id == "" || id == other.host || id == other.pool || slices.Contains(other.backing, id) {
			return false
		}
	}
	return other.host != "" && other.pool != "" && !slices.Contains(other.backing, "")
}

type baseRoot struct {
	root          *os.Root
	mount, volume string
	flags         uint64
}

func (b *baseRoot) check(need uint64) error {
	if err := checkVolume(b.root, b.root.Name(), b.mount); err != nil {
		return err
	}
	id, flags, err := localfs.VolumeState(b.root.Name())
	if err != nil || id != b.volume || flags != b.flags {
		return unavailable()
	}
	dir, err := b.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	id, free, total, err := localfs.VolumeUsage(dir)
	if err != nil || id != b.volume {
		return unavailable()
	}
	floor := Floor(total)
	if runtime.GOOS == "darwin" {
		floor = max(floor, 40<<30)
	}
	if need > 0 && (free < floor || need > free-floor) {
		return ErrNoRoom
	}
	return nil
}

// Open an existing parent only. On first use create an exclusive private
// child, sync its identity and reopen it. A restart must supply that ID.
func openBase(parent, mount, id string) (*baseRoot, string, error) {
	p, err := os.OpenRoot(parent)
	if err != nil {
		return nil, "", err
	}
	defer p.Close()
	if err := checkVolume(p, parent, mount); err != nil {
		return nil, "", err
	}
	volume, flags, err := localfs.VolumeState(parent)
	if err != nil {
		return nil, "", err
	}
	const name = ".myce-base"
	if id == "" {
		if err := p.Mkdir(name, 0700); err != nil {
			return nil, "", err
		}
		id = rand.Text()
		f, err := p.OpenFile(filepath.Join(name, "identity"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, "", err
		}
		_, err = f.WriteString(volume + "\n" + id)
		if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
			return nil, "", err
		}
		for _, path := range []string{name, "."} {
			if err := syncDirectory(p, path); err != nil {
				return nil, "", err
			}
		}
	}
	info, err := p.Lstat(name)
	if err != nil || !info.IsDir() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return nil, "", errors.New("need a private base directory")
	}
	root, err := p.OpenRoot(name)
	if err != nil {
		return nil, "", err
	}
	b := &baseRoot{root, mount, volume, flags}
	if err := b.check(0); err != nil {
		root.Close()
		return nil, "", err
	}
	got, err := root.ReadFile("identity")
	if err != nil || string(got) != volume+"\n"+id {
		root.Close()
		return nil, "", errors.New("base identity changed")
	}
	return b, id, nil
}

func syncDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// Flat, exclusive names avoid following any caller-controlled subdirectory.
// Verify through a fresh descriptor before returning custody to the caller.
func (b *baseRoot) copy(ctx context.Context, src io.Reader, ref contract.FileRef, budget *NASCopyBudget) error {
	if !validRef(ref) {
		return ErrIntegrity
	}
	if err := b.check(0); err != nil {
		return err
	}
	name := ref.SHA256
	if info, err := b.root.Lstat(name); err == nil {
		if !info.Mode().IsRegular() {
			return ErrIntegrity
		}
		if err := verifyColdFile(ctx, b.root, name, ref, b.mount != ""); err != nil {
			return err
		}
		return errors.Join(syncDirectory(b.root, "."), b.check(0))
	} else if !missing(err) {
		return err
	}
	if err := b.check(uint64(ref.SizeBytes) + 4096); err != nil {
		return err
	}
	tmp := rand.Text()
	f, err := b.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer b.root.Remove(tmp)
	n, err := io.Copy(f, budget.reader(ctx, io.LimitReader(src, ref.SizeBytes)))
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if n != ref.SizeBytes {
		return ErrIntegrity
	}
	if err := verifyColdFile(ctx, b.root, tmp, ref, b.mount != ""); err != nil {
		return err
	}
	if err := b.check(0); err != nil {
		return err
	}
	if err := b.root.Link(tmp, name); err != nil {
		return err
	}
	return errors.Join(syncDirectory(b.root, "."), b.check(0))
}

// Progress has a private name per upload. Only the committed prefix is
// authoritative: a failed multi-base write can leave an unacknowledged tail.
func (b *baseRoot) appendPrefix(ctx context.Context, name string, src io.ReaderAt, offset int64, ref contract.FileRef, budget *NASCopyBudget) error {
	if !validRef(ref) || offset < 0 || offset > ref.SizeBytes {
		return ErrIntegrity
	}
	if err := b.check(uint64(ref.SizeBytes-offset) + 4096); err != nil {
		return err
	}
	flags := os.O_WRONLY
	var size int64
	if offset == 0 {
		// A new session can reuse a digest after expiry or failed publication.
		if err := b.root.Remove(name); err != nil && !missing(err) {
			return err
		}
		flags |= os.O_CREATE | os.O_EXCL
	} else {
		info, err := b.root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() || info.Size() < offset {
			return ErrIntegrity
		}
		size = info.Size()
	}
	if size != offset || offset < ref.SizeBytes {
		f, err := b.root.OpenFile(name, flags, 0600)
		if err != nil {
			return err
		}
		if err := f.Truncate(offset); err != nil {
			f.Close()
			return err
		}
		suffix := io.NewSectionReader(src, offset, ref.SizeBytes-offset)
		_, err = io.Copy(io.NewOffsetWriter(f, offset), budget.reader(ctx, suffix))
		if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
	}
	if err := verifyColdFile(ctx, b.root, name, ref, b.mount != ""); err != nil {
		return err
	}
	return errors.Join(syncDirectory(b.root, "."), b.check(0))
}

// A reader of a committed prefix must never see a later, failed PATCH.
type trialRead struct {
	*io.SectionReader
	file *os.File
}

func (r *trialRead) Close() error { return r.file.Close() }

func (b *baseRoot) read(name string, ref contract.FileRef) (*trialRead, error) {
	if err := b.check(0); err != nil {
		return nil, err
	}
	f, err := b.root.Open(name)
	if err != nil {
		return nil, err
	}
	data := io.NewSectionReader(f, 0, ref.SizeBytes)
	var verify io.ReaderAt = data
	if name == ref.SHA256 {
		verify = f // immutable blobs must also have the exact length
	}
	got, err := hashReader(verify)
	if err != nil || got != ref {
		f.Close()
		return nil, ErrIntegrity
	}
	return &trialRead{data, f}, nil
}

func prefixRef(sum []byte, offset int64) contract.FileRef {
	return contract.FileRef{SHA256: hex.EncodeToString(sum), SizeBytes: offset}
}
