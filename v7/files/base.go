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

func (b *baseRoot) read(ref contract.FileRef) (*os.File, error) {
	if err := b.check(0); err != nil {
		return nil, err
	}
	f, err := b.root.Open(ref.SHA256)
	if err != nil {
		return nil, err
	}
	got, err := hashReader(f)
	if err != nil || got != ref {
		f.Close()
		return nil, ErrIntegrity
	}
	return f, nil
}

func prefixRef(sum []byte, offset int64) contract.FileRef {
	return contract.FileRef{SHA256: hex.EncodeToString(sum), SizeBytes: offset}
}
