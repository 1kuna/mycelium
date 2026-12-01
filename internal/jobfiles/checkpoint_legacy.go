package jobfiles

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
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

// ReadLegacy describes the exact bytes to migrate from a selected predecessor
// attempt or its verified store copy. Its caller still verifies the declared
// identities during the transfer and applies the accepted floor.
func ReadLegacy(ctx context.Context, dir, layout string, jobRoot bool) (Generation, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Generation{}, err
	}
	defer root.Close()
	switch layout {
	case LegacyLocalFirst:
		return readLegacyLocalFirst(ctx, root)
	case LegacyImplicit:
		return readLegacyImplicit(ctx, root, jobRoot)
	default:
		return Generation{}, ErrGenerationInvalid
	}
}

func readLegacyLocalFirst(ctx context.Context, root *os.Root) (Generation, error) {
	f, err := OpenRegular(root, GenerationMarker)
	if err != nil {
		return Generation{}, err
	}
	data, err := readMarker(f)
	if err != nil {
		return Generation{}, err
	}
	var marker struct {
		Protocol   string     `json:"protocol"`
		Checkpoint Generation `json:"myce_checkpoint"`
	}
	save := &marker.Checkpoint
	if len(data) > maxMarkerBytes || json.Unmarshal(data, &marker) != nil ||
		marker.Protocol != legacyProtocol || save.Number <= 0 || len(save.Files) != 1 {
		return Generation{}, ErrGenerationInvalid
	}
	name := GenerationDir(save.Number) + ".json"
	expected, ok := save.Files[name]
	if !ok || expected.SizeBytes > maxMarkerBytes || expected.Validate() != nil {
		return Generation{}, ErrGenerationInvalid
	}
	f, err = OpenRegular(root, name)
	if err != nil {
		return Generation{}, err
	}
	payload, err := readMarker(f)
	if err != nil {
		return Generation{}, err
	}
	if refForBytes(payload) != expected {
		return Generation{}, ErrIntegrity
	}
	var saved struct {
		Meta struct {
			Number int64 `json:"generation"`
		} `json:"myce_checkpoint"`
		Value json.RawMessage `json:"value"`
	}
	if json.Unmarshal(payload, &saved) != nil || saved.Meta.Number != save.Number || saved.Value == nil {
		return Generation{}, ErrGenerationInvalid
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	save.Files[GenerationMarker] = refForBytes(data)
	return *save, nil
}

func readLegacyImplicit(ctx context.Context, root *os.Root, jobRoot bool) (Generation, error) {
	save := Generation{Number: -1, Files: Manifest{}}
	err := fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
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
		if !entry.Type().IsRegular() || len(save.Files) >= 1024 {
			return ErrGenerationInvalid
		}
		ref, number, err := readLegacyFile(ctx, root, name)
		if err != nil {
			return err
		}
		save.Files[name] = ref
		save.Number = max(save.Number, number)
		return nil
	})
	if err != nil {
		return Generation{}, err
	}
	_, err = ValidateManifest(save.Files)
	return save, err
}

func readLegacyFile(ctx context.Context, root *os.Root, name string) (Ref, int64, error) {
	f, err := OpenRegular(root, name)
	if err != nil {
		return Ref{}, 0, err
	}
	defer f.Close()
	if !strings.HasSuffix(name, ".json") {
		ref, err := IdentifyOpen(ctx, f)
		return ref, 0, err
	}
	data, err := io.ReadAll(contextReader{ctx, f})
	if err != nil {
		return Ref{}, 0, err
	}
	ref := refForBytes(data)
	var save map[string]json.RawMessage
	if json.Unmarshal(data, &save) != nil {
		return ref, 0, nil // Ordinary legacy JSON need not report a generation.
	}
	var metadata map[string]json.RawMessage
	if json.Unmarshal(save["myce_checkpoint"], &metadata) != nil || metadata["generation"] == nil {
		return ref, 0, nil
	}
	number, err := strconv.ParseInt(string(metadata["generation"]), 10, 64)
	if err != nil || number <= 0 {
		return Ref{}, 0, ErrGenerationInvalid
	}
	return ref, number, nil
}

// ConvertLegacy writes a canonical generation into a private, exact-attempt
// stage. The source remains the resume floor until the queue accepts it.
func ConvertLegacy(ctx context.Context, source, stage, layout string, save Generation) (Generation, error) {
	return ConvertLegacyAt(ctx, source, stage, layout, save, max(1, save.Number))
}

// ConvertLegacyAt installs a successor of an already migrated generation.
// The accepted local generation remains present until the new marker is durable.
func ConvertLegacyAt(ctx context.Context, source, stage, layout string, save Generation, number int64) (Generation, error) {
	if len(save.Files) == 0 || number < max(1, save.Number) || layout != LegacyImplicit && layout != LegacyLocalFirst {
		return Generation{}, ErrGenerationInvalid
	}
	if _, err := ValidateManifest(save.Files); err != nil {
		return Generation{}, err
	}
	src, err := os.OpenRoot(source)
	if err != nil {
		return Generation{}, err
	}
	defer src.Close()
	dst, err := os.OpenRoot(stage)
	if err != nil {
		return Generation{}, err
	}
	defer dst.Close()
	dir := GenerationDir(number)
	prefix := path.Join(dir, "legacy")
	files := Manifest{}
	for name, ref := range save.Files {
		files[path.Join(prefix, name)] = ref
	}
	if err := installLegacyFiles(ctx, src, dst, dir, prefix, save.Files); err != nil {
		return Generation{}, err
	}
	marker := Marker{Protocol: CheckpointProtocol}
	marker.Checkpoint.Generation = Generation{Number: number, Files: files}
	marker.Checkpoint.LegacyNumber, marker.Checkpoint.LegacyLayout = &save.Number, layout
	if err := syncGenerationDirectories(ctx, dst, files); err != nil {
		return Generation{}, err
	}
	data, err := json.Marshal(marker)
	if err != nil {
		return Generation{}, err
	}
	if err := writeRecord(dst, GenerationMarker, data); err != nil {
		return Generation{}, err
	}
	files[GenerationMarker] = refForBytes(data)
	return marker.Checkpoint.Generation, nil
}

func installLegacyFiles(ctx context.Context, src, dst *os.Root, dir, prefix string, files Manifest) error {
	if _, err := dst.Lstat(prefix); err == nil {
		for name, ref := range files {
			if err := verifyAt(ctx, dst, path.Join(prefix, name), ref); err != nil {
				return err
			}
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := makeDirectories(dst, dir); err != nil {
		return err
	}
	stage := path.Join(dir, ".generation-"+rand.Text()+".tmp")
	if err := dst.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer dst.RemoveAll(stage)
	if err := copyLegacyFiles(ctx, src, dst, stage, files); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return dst.Rename(stage, prefix)
}

// CaptureLegacy copies exactly the named generation and confirms that its
// old-format manifest still describes the source before offering the copy.
func CaptureLegacy(ctx context.Context, source, stage, layout string, save Generation) error {
	if err := MaterializeFiles(ctx, source, stage, save.Files); err != nil {
		return err
	}
	latest, err := ReadLegacy(ctx, source, layout, false)
	if err != nil {
		return err
	}
	if !equalGeneration(save, latest) {
		return errors.New("checkpoint changed during capture; retry")
	}
	return nil
}

// MaterializeFiles fills an attempt-private directory using the verified
// identities of named files beneath the supplied source.
func MaterializeFiles(ctx context.Context, source, stage string, files Manifest) error {
	if _, err := ValidateManifest(files); err != nil {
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
	return copyLegacyFiles(ctx, src, dst, ".", files)
}

func copyLegacyFiles(ctx context.Context, src, dst *os.Root, stage string, files Manifest) error {
	staged := Manifest{}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		ref := files[name]
		target := path.Join(stage, name)
		if err := makeDirectories(dst, path.Dir(target)); err != nil {
			return err
		}
		f, err := OpenRegular(src, name)
		if err != nil {
			return err
		}
		_, err = CopyInput(ctx, f, filepath.Join(dst.Name(), target), &ref)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
		staged[target] = ref
	}
	return syncGenerationDirectories(ctx, dst, staged)
}
