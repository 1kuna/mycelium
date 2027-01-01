package install

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"mycelium/v7/localfs"
)

const attachChecksums = "SHA256SUMS"

func attachGeneration(manifest []byte) string { return fmt.Sprintf("%x", sha256.Sum256(manifest)) }

func programName(kind string) string { return "myce-" + strings.ReplaceAll(kind, "/", "-") }

func attachProgramsDir(state string) string {
	return filepath.Join(filepath.Dir(IdentityPath(state)), "attach-programs")
}

// Read only the named programs supported by the attach line.
func attachChecksumsFor(dir string) (map[string]string, []byte, error) {
	data, err := os.ReadFile(filepath.Join(dir, attachChecksums))
	if err != nil {
		return nil, nil, err
	}
	names := make(map[string]string, len(Targets))
	for _, target := range Targets {
		kind := target.OS + "/" + target.Arch
		names[programName(kind)] = kind
	}
	sums := make(map[string]string, len(names))
	for line := range strings.Lines(string(data)) {
		f := strings.Fields(line)
		if len(f) != 2 || !hex64.MatchString(f[0]) || names[f[1]] == "" || sums[names[f[1]]] != "" {
			return nil, nil, errors.New("invalid attach checksums; rebuild the hub programs")
		}
		sums[names[f[1]]] = f[0]
	}
	return sums, data, nil
}

// installAttachPrograms binds a source bundle to the exact hub build it
// contains. Approving a signed release or replacing the hub binary stops
// earlier programs from being advertised.
func (s Setup) installAttachPrograms(src string, dry bool) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	nativeSum, _, err := fileSum(exe)
	if err != nil {
		return err
	}
	sums, manifest, err := attachChecksumsFor(src)
	if err != nil {
		return err
	}
	here := runtime.GOOS + "/" + runtime.GOARCH
	if sums[here] != nativeSum {
		return errors.New("run install queue with the myce for this computer from the same hub programs folder")
	}
	dir := attachProgramsDir(s.State())
	for kind, want := range sums {
		if kind == here {
			continue // the hub already installs this binary
		}
		name := programName(kind)
		got, _, err := fileSum(filepath.Join(src, name))
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("%s does not match its checksum; rebuild the hub programs", name)
		}
	}
	if dry {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(dir, ".attach-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	for kind, want := range sums {
		if kind == here {
			continue
		}
		name := programName(kind)
		f, err := os.Open(filepath.Join(src, name))
		if err != nil {
			return err
		}
		err = localfs.PublishTemp(filepath.Join(stage, name), ".attach-*", func(dst *os.File) error {
			h := sha256.New()
			if _, err := io.Copy(io.MultiWriter(dst, h), f); err != nil {
				return err
			}
			if fmt.Sprintf("%x", h.Sum(nil)) != want {
				return fmt.Errorf("%s does not match its checksum; rebuild the hub programs", name)
			}
			return dst.Sync()
		}, os.Rename)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	if err := localfs.WriteDurable(filepath.Join(stage, attachChecksums), manifest); err != nil {
		return err
	}
	generation := filepath.Join(dir, attachGeneration(manifest))
	if err := os.Rename(stage, generation); err != nil {
		// Identical concurrent installs may already have published this bundle.
		if info, statErr := os.Stat(generation); statErr != nil || !info.IsDir() {
			return err
		}
	}
	if err := localfs.SyncParent(generation); err != nil {
		return err
	}
	// A script pins its generation so a newer manifest cannot change the
	// programs it downloads. Published generations are never edited.
	return localfs.WriteDurable(filepath.Join(dir, attachChecksums), manifest)
}
