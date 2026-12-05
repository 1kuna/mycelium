package jobfiles

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	LegacyImplicit   = "implicit"
	LegacyLocalFirst = "local_first"
	legacyProtocol   = "checkpoint-local-first-v1"
)

// The old app directory is embedded beneath the accepted generation. Keep
// the names and digests so old commands can resume with their original layout.
func preservesLegacy(old *Generation, next Generation, floor int64) bool {
	if old == nil {
		return next.Number >= floor
	}
	return next.Number == max(1, old.Number) && SameLegacyPayload(*old, next)
}

// SameLegacyPayload compares the application files embedded in a generation.
func SameLegacyPayload(old, next Generation) bool {
	if len(next.Files) != len(old.Files)+1 {
		return false
	}
	prefix := GenerationDir(next.Number) + "/legacy"
	for name, ref := range old.Files {
		if next.Files[path.Join(prefix, name)] != ref {
			return false
		}
	}
	return true
}

// LegacyError identifies which conversion operation failed. The underlying
// error can include private paths and is for the local caller only.
type LegacyError struct {
	Phase string
	Err   error
}

func (e *LegacyError) Error() string { return e.Phase + ": " + e.Err.Error() }
func (e *LegacyError) Unwrap() error { return e.Err }

// CaptureLegacy copies a legacy save to an empty private directory and
// identifies the bytes copied through each source descriptor.
func CaptureLegacy(ctx context.Context, source, stage, layout string, jobRoot bool, reserve func(int64) (func(), error)) (save Generation, captureErr error) {
	phase := "open_source"
	defer func() {
		if captureErr != nil {
			captureErr = &LegacyError{Phase: phase, Err: captureErr}
		}
	}()
	src, err := os.OpenRoot(source)
	if err != nil {
		return Generation{}, err
	}
	defer src.Close()
	phase = "stage"
	dst, err := os.OpenRoot(stage)
	if err != nil {
		return Generation{}, err
	}
	defer dst.Close()
	copyFile := func(name string, expected *Ref) (Ref, error) {
		phase = "copy"
		return copyLegacyFile(ctx, src, dst, name, expected, layout, reserve)
	}
	save = Generation{Number: -1, Files: Manifest{}}
	switch layout {
	case LegacyLocalFirst:
		ref, err := copyFile(GenerationMarker, nil)
		if err != nil {
			return Generation{}, err
		}
		phase = "validate"
		data, err := dst.ReadFile(GenerationMarker)
		if err != nil {
			return Generation{}, err
		}
		var marker struct {
			Protocol   string     `json:"protocol"`
			Checkpoint Generation `json:"myce_checkpoint"`
		}
		if json.Unmarshal(data, &marker) != nil || marker.Protocol != legacyProtocol ||
			marker.Checkpoint.Number <= 0 || len(marker.Checkpoint.Files) != 1 {
			return Generation{}, ErrGenerationInvalid
		}
		name := GenerationDir(marker.Checkpoint.Number) + ".json"
		expected, ok := marker.Checkpoint.Files[name]
		if !ok {
			return Generation{}, ErrGenerationInvalid
		}
		payloadRef, err := copyFile(name, &expected)
		if err != nil {
			return Generation{}, err
		}
		phase = "validate"
		payload, err := dst.ReadFile(name)
		if err != nil {
			return Generation{}, err
		}
		var value struct {
			Value json.RawMessage `json:"value"`
		}
		number, err := legacyJSONNumber(payload)
		if err != nil || number != marker.Checkpoint.Number || json.Unmarshal(payload, &value) != nil || value.Value == nil {
			return Generation{}, ErrGenerationInvalid
		}
		save.Number = number
		save.Files[GenerationMarker], save.Files[name] = ref, payloadRef
	case LegacyImplicit:
		phase = "scan"
		err := fs.WalkDir(src.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			phase = "scan"
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.IsDir() {
				if name == "output" || jobRoot && path.Dir(name) == "." && strings.HasPrefix(name, "attempt-") ||
					strings.HasSuffix(name, ".tmp") {
					return fs.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(name, ".tmp") {
				return nil
			}
			if !entry.Type().IsRegular() || !relativeName(name) || len(save.Files) >= 1024 {
				return ErrGenerationInvalid
			}
			ref, err := copyFile(name, nil)
			if err != nil {
				return err
			}
			save.Files[name] = ref
			save.Number = max(save.Number, 0)
			if strings.HasSuffix(name, ".json") {
				phase = "validate"
				data, err := dst.ReadFile(name)
				if err != nil {
					return err
				}
				number, err := legacyJSONNumber(data)
				if err != nil {
					return err
				}
				save.Number = max(save.Number, number)
			}
			return nil
		})
		if err != nil {
			return Generation{}, err
		}
	default:
		return Generation{}, ErrGenerationInvalid
	}
	phase = "validate"
	if err := save.Files.Validate(); err != nil {
		return Generation{}, errors.Join(ErrGenerationInvalid, err)
	}
	phase = "sync"
	return save, syncGenerationDirectories(ctx, dst, save.Files)
}

func legacyJSONNumber(data []byte) (int64, error) {
	var save map[string]json.RawMessage
	var meta map[string]json.RawMessage
	var number int64
	if json.Unmarshal(data, &save) != nil || json.Unmarshal(save["myce_checkpoint"], &meta) != nil || meta["generation"] == nil {
		return 0, nil // Ordinary legacy JSON need not report a generation.
	}
	if json.Unmarshal(meta["generation"], &number) != nil || number <= 0 {
		return 0, ErrGenerationInvalid
	}
	return number, nil
}

func copyLegacyFile(ctx context.Context, src, dst *os.Root, name string, expected *Ref, layout string, reserve func(int64) (func(), error)) (Ref, error) {
	if err := makeDirectories(dst, path.Dir(name)); err != nil {
		return Ref{}, err
	}
	f, err := OpenRegular(src, name)
	if err != nil {
		return Ref{}, err
	}
	defer f.Close()
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	return CopyInput(ctx, f, filepath.Join(dst.Name(), name), expected, InputOptions{Admit: func(size int64) error {
		if layout == LegacyLocalFirst && size > maxMarkerBytes {
			return ErrGenerationInvalid
		}
		if reserve == nil {
			return nil
		}
		var err error
		release, err = reserve(size)
		return err
	}})
}

// InstallLegacy publishes an already captured save. The numbered directory
// appears whole, and the previous marker stays current until the final rename.
func InstallLegacy(ctx context.Context, dest, captured, layout string, save Generation, number int64) (installErr error) {
	defer func() {
		if installErr != nil {
			installErr = &LegacyError{Phase: "install", Err: installErr}
		}
	}()
	if len(save.Files) == 0 || number < max(1, save.Number) {
		return ErrGenerationInvalid
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	// An interrupted install or an older worker can leave a numbered directory
	// without a marker. Leave it alone until an accepted save retires it.
	for {
		_, err := root.Lstat(GenerationDir(number))
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return err
		}
		if number == math.MaxInt64 {
			return ErrGenerationInvalid
		}
		number++
	}
	dir := GenerationDir(number)
	stage := ".generation-" + rand.Text() + ".tmp"
	if err := root.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer func() { installErr = errors.Join(installErr, root.RemoveAll(stage)) }()
	if err := os.Rename(captured, filepath.Join(dest, stage, "legacy")); err != nil {
		return err
	}
	if err := syncDir(root, stage); err != nil {
		return err
	}
	marker := Marker{Protocol: CheckpointProtocol}
	files := make(Manifest, len(save.Files))
	for name, ref := range save.Files {
		files[path.Join(dir, "legacy", name)] = ref
	}
	marker.Checkpoint.Generation = Generation{Number: number, Files: files}
	marker.Checkpoint.LegacyNumber, marker.Checkpoint.LegacyLayout = &save.Number, layout
	data, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	if len(data) > maxMarkerBytes {
		return ErrGenerationInvalid
	}
	record := stage + ".marker.tmp"
	if err := writeRecord(root, record, data); err != nil {
		return err
	}
	defer root.Remove(record)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(stage, dir); err != nil {
		return err
	}
	if err := syncDir(root, "."); err != nil {
		return errors.Join(err, root.RemoveAll(dir))
	}
	if err := root.Rename(record, GenerationMarker); err != nil {
		return errors.Join(err, root.RemoveAll(dir))
	}
	return syncDir(root, ".")
}

// MaterializeFiles fills an attempt-private directory using the verified
// identities of named files beneath the supplied source.
func MaterializeFiles(ctx context.Context, source, stage string, files Manifest) error {
	if err := files.Validate(); err != nil {
		return err
	}
	src, err := os.OpenRoot(source)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenRoot(stage)
	if err != nil {
		return err
	}
	defer dst.Close()
	for name, ref := range files {
		if _, err := copyLegacyFile(ctx, src, dst, name, &ref, "", nil); err != nil {
			return err
		}
	}
	return syncGenerationDirectories(ctx, dst, files)
}
