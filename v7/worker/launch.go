package worker

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/internal/launch"
	"mycelium/v7/localfs"
)

// Only the check-in loop owns this cache. One independent bulk transfer
// runs at a time. A partial download never appears in a round inventory.
type launchCache struct {
	pins     []launchPin
	transfer chan launchPin
	fetching contract.LaunchVersion
	cancel   context.CancelFunc
}

type launchPin struct {
	version contract.LaunchVersion
	header  launch.Header
	path    string
	info    os.FileInfo
}

func pinPath(root string, version contract.LaunchVersion) (string, bool) {
	if len(version.Digest) != 64 || version.Bytes <= 4 {
		return "", false
	}
	if _, err := hex.DecodeString(version.Digest); err != nil {
		return "", false
	}
	return filepath.Join(root, "launches", version.Digest), true
}

func removePin(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return localfs.SyncParent(path)
}

// Only an outstanding journal can use a predecessor's session-bound pin.
// The exclusive ledger lock covers this pass before any transfer starts.
func discardUnownedPins(root string, records []record) error {
	dir := filepath.Join(root, "launches")
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	owned := make(map[string]bool)
	for _, rec := range records {
		if rec.Pin != nil && rec.Deletion == nil && !rec.Released {
			owned[rec.Pin.Digest] = true
		}
	}
	for _, file := range files {
		name := file.Name()
		digest := strings.TrimSuffix(name, ".partial")
		if file.IsDir() || owned[name] || len(digest) != 64 {
			continue
		}
		if _, err := hex.DecodeString(digest); err != nil {
			continue
		}
		if err := removePin(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

func (p launchPin) current() bool {
	info, err := os.Lstat(p.path)
	return err == nil && info.Mode().IsRegular() && os.SameFile(p.info, info) && info.Size() == p.version.Bytes &&
		info.ModTime().Equal(p.info.ModTime()) && info.Mode().Perm()&0222 == 0
}

func (p launchPin) materialize(l contract.Launch) contract.Launch {
	out := p.header.Launch
	if out.Extension != nil {
		out.Variant = env.BindExtensionRecipes(out.Variant, out.Extension)
	}
	out.Pin, out.InputFile = &p.version, p.path
	// The local role can be stricter than the frozen queue descriptor.
	if l.NoRetainedData {
		privateLaunch(&out)
	}
	out.PlannedOn, out.StartBy, out.Interruption = l.PlannedOn, l.StartBy, l.Interruption
	return out
}

func readPin(path string, version contract.LaunchVersion) (launchPin, error) {
	pin := launchPin{version: version, path: path}
	file, err := os.Open(path)
	if err != nil {
		return pin, err
	}
	defer file.Close()
	pin.info, err = file.Stat()
	if err != nil {
		return pin, err
	}
	pin.header, err = launch.Read(file, version, nil)
	if err != nil || !pin.current() {
		return pin, launch.ErrInvalid
	}
	return pin, nil
}

func restorePin(root string, rec *record) error {
	path, ok := pinPath(root, *rec.Pin)
	if !ok || rec.Pin.Ref != rec.Ref || rec.Launch.Ref != rec.Ref {
		return launch.ErrInvalid
	}
	pin, err := readPin(path, *rec.Pin)
	if err != nil {
		return err
	}
	rec.Launch = pin.materialize(rec.Launch)
	return nil
}

func (w *worker) stagedVersions() []contract.LaunchVersion {
	cache := &w.launches
	select {
	case pin := <-cache.transfer:
		cache.cancel()
		cache.transfer = nil
		if pin.info != nil && pin.header.Machine == w.cfg.Node.Host && pin.header.Session == w.session && pin.header.Ledger == w.ledger {
			cache.pins = append(cache.pins, pin)
			cache.fetching = contract.LaunchVersion{}
		}
	default:
	}
	cache.pins = slices.DeleteFunc(cache.pins, func(pin launchPin) bool { return !pin.current() })
	versions := make([]contract.LaunchVersion, len(cache.pins))
	for i, pin := range cache.pins {
		versions[i] = pin.version
	}
	return versions
}

func (w *worker) resolveLaunches(c contract.Checkin, reply *contract.CheckinReply) {
	cache := &w.launches
	var used []contract.LaunchVersion
	for i := range reply.Directives {
		d := &reply.Directives[i]
		if d.Action != contract.ActStart {
			continue
		}
		d.Launch = nil
		p := d.Permit
		if p == nil || uint64(p.Ordinal) >= uint64(len(c.Staged)) || uint64(p.Ordinal) >= uint64(len(cache.pins)) {
			continue
		}
		pin := cache.pins[p.Ordinal]
		if pin.version != c.Staged[p.Ordinal] || d.Ref != pin.version.Ref || p.Digest != pin.version.Digest || !pin.current() {
			continue
		}
		l := pin.materialize(contract.Launch{PlannedOn: p.PlannedOn, StartBy: p.StartBy, Interruption: p.Interruption})
		d.Launch = &l
		used = append(used, pin.version)
	}
	cache.pins = slices.DeleteFunc(cache.pins, func(pin launchPin) bool {
		if w.ownsLaunchPin(pin.version) {
			return true // remove the staging entry, leaving the file with custody
		}
		if slices.Contains(used, pin.version) {
			return false // apply transfers ownership only if it accepts the start
		}
		if c.Retry || c.Sample.MemoryStale || slices.Contains(reply.Offers, pin.version) {
			return false
		}
		return removePin(pin.path) == nil
	})
	if cache.fetching.Digest != "" && !c.Retry && !c.Sample.MemoryStale && !slices.Contains(reply.Offers, cache.fetching) {
		if cache.transfer != nil {
			cache.cancel()
			return
		}
		path, _ := pinPath(w.cfg.Node.StateRoot, cache.fetching)
		if err := removePin(path + ".partial"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return
		}
		cache.fetching = contract.LaunchVersion{}
	}
	if cache.transfer != nil {
		return
	}
	for _, version := range reply.Offers {
		if slices.Contains(c.Staged, version) || w.ownsLaunchPin(version) {
			continue
		}
		path, ok := pinPath(w.cfg.Node.StateRoot, version)
		if !ok {
			continue
		}
		done := make(chan launchPin, 1)
		ctx, cancel := context.WithCancel(w.ctx)
		cache.transfer, cache.fetching, cache.cancel = done, version, cancel
		w.wg.Go(func() {
			defer cancel()
			pin, err := w.downloadLaunch(ctx, path, version)
			if err != nil {
				pin = launchPin{}
			}
			done <- pin
			w.poke()
		})
		break
	}
}

func (w *worker) ownsLaunchPin(version contract.LaunchVersion) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	a := w.attempts[version.Ref]
	return a != nil && a.rec.Pin != nil && *a.rec.Pin == version
}

type limitedWriter struct {
	dst  io.Writer
	left int64
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.left {
		return 0, launch.ErrInvalid
	}
	n, err := w.dst.Write(p)
	w.left -= int64(n)
	return n, err
}

func (w *worker) downloadLaunch(ctx context.Context, path string, version contract.LaunchVersion) (launchPin, error) {
	if pin, err := readPin(path, version); err == nil {
		return pin, nil
	}
	var empty launchPin
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return empty, err
	}
	if err := localfs.SyncParent(dir); err != nil {
		return empty, err
	}
	temp := path + ".partial"
	// A crash may leave a verified, read-only file just short of the
	// atomic rename. Reverify it before completing publication.
	flags := os.O_CREATE | os.O_RDWR
	if info, err := os.Lstat(temp); err == nil {
		if !info.Mode().IsRegular() {
			return empty, launch.ErrInvalid
		}
		if info.Mode().Perm()&0222 == 0 {
			if info.Size() != version.Bytes {
				return empty, errors.Join(launch.ErrInvalid, removePin(temp))
			}
			flags = os.O_RDONLY
		}
	}
	file, err := os.OpenFile(temp, flags, 0600)
	if err != nil {
		return empty, err
	}
	defer file.Close()
	offset, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		return empty, err
	}
	if offset > version.Bytes {
		_ = os.Remove(temp)
		return empty, launch.ErrInvalid
	}
	if offset < version.Bytes {
		dst := &limitedWriter{dst: file, left: version.Bytes - offset}
		err := w.cfg.FetchLaunch(ctx, contract.LaunchRequest{
			Machine: w.cfg.Node.Host, Session: w.session, Ledger: w.ledger, Version: version, Offset: offset,
		}, dst)
		if err != nil || dst.left != 0 {
			return empty, errors.Join(err, io.ErrUnexpectedEOF, file.Sync())
		}
	}
	header, err := launch.Read(file, version, nil)
	if err != nil || header.Machine != w.cfg.Node.Host || header.Session != w.session || header.Ledger != w.ledger {
		_ = os.Remove(temp)
		return empty, launch.ErrInvalid
	}
	if flags != os.O_RDONLY {
		if err := file.Chmod(0400); err != nil {
			return empty, err
		}
	}
	if err := file.Sync(); err != nil {
		return empty, err
	}
	info, err := file.Stat()
	if err != nil {
		return empty, err
	}
	if err := file.Close(); err != nil {
		return empty, err
	}
	if err := os.Rename(temp, path); err != nil {
		return empty, err
	}
	if err := localfs.SyncParent(path); err != nil {
		return empty, err
	}
	return launchPin{version: version, path: path, info: info, header: header}, nil
}
