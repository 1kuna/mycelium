package bytestore

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// A checkpoint generation is the immutable folder generation-N plus the
// marker generation.json that names its files; the marker is written last.
const (
	CheckpointProtocol = "checkpoint-local-files-v1"
	GenerationMarker   = "generation.json"
	GenerationAck      = ".myce-accepted.json"
	// GenerationSending holds the exact marker being published: the helper
	// keeps that generation's folder and may write newer markers meanwhile.
	GenerationSending = ".myce-sending.json"
	LegacyImplicit    = "implicit"
	LegacyLocalFirst  = "local_first"
	legacyProtocol    = "checkpoint-local-first-v1"
	maxMarkerBytes    = 1 << 20
)

type Generation struct {
	Number int64    `json:"generation"`
	Files  Manifest `json:"files"`
}

type Marker struct {
	Protocol   string `json:"protocol"`
	Checkpoint struct {
		Generation
		SaveSeconds  float64 `json:"save_seconds"`
		LegacyNumber *int64  `json:"legacy_generation,omitempty"`
		LegacyLayout string  `json:"legacy_layout,omitempty"`
	} `json:"myce_checkpoint"`
}

func GenerationDir(n int64) string { return "generation-" + strconv.FormatInt(n, 10) }

var (
	ErrGenerationInvalid  = errors.New("expected a complete local-files generation manifest")
	ErrGenerationConflict = errors.New("accepted checkpoint generation cannot change bytes")
	ErrGenerationStale    = errors.New("checkpoint generation belongs to a stale attempt or precedes the accepted floor")
	ErrGenerationPending  = errors.New("file generation is waiting for durable NAS delivery")
)

// DecodeMarker checks a marker and adds the marker's own identity to its files.
func DecodeMarker(data []byte) (Marker, error) {
	var marker Marker
	saved := &marker.Checkpoint
	if len(data) > maxMarkerBytes || json.Unmarshal(data, &marker) != nil ||
		marker.Protocol != CheckpointProtocol || saved.Number <= 0 || len(saved.Files) == 0 ||
		saved.LegacyLayout != "" && (saved.LegacyNumber == nil || saved.LegacyLayout != LegacyImplicit && saved.LegacyLayout != LegacyLocalFirst) {
		return Marker{}, ErrGenerationInvalid
	}
	if err := saved.Files.Validate(); err != nil {
		return Marker{}, errors.Join(ErrGenerationInvalid, err)
	}
	for name := range saved.Files {
		if !strings.HasPrefix(name, GenerationDir(saved.Number)+"/") {
			return Marker{}, ErrGenerationInvalid
		}
	}
	saved.Files[GenerationMarker] = RefOf(data)
	return marker, nil
}

func readMarker(root *os.Root, name string) (Marker, []byte, error) {
	data, err := readRecord(root, name, maxMarkerBytes+1)
	if err != nil {
		return Marker{}, nil, err
	}
	marker, err := DecodeMarker(data)
	return marker, data, err
}

func ReadMarker(dir string) (Marker, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Marker{}, err
	}
	defer root.Close()
	marker, _, err := readMarker(root, GenerationMarker)
	return marker, err
}

// SendingMarker picks the newest generation to publish. It withdraws the
// previous pick first, so the helper retires nothing while the worker picks,
// and records the marker's exact bytes in GenerationSending.
func SendingMarker(dir string) (Marker, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Marker{}, err
	}
	defer root.Close()
	if err := removeIfPresent(root, GenerationSending); err != nil {
		return Marker{}, err
	}
	marker, data, err := readMarker(root, GenerationMarker)
	if err != nil {
		return Marker{}, err
	}
	return marker, writeRecord(root, GenerationSending, data, 0600, false)
}

// SentName is the local file a published generation's file is read from.
func SentName(name string) string {
	if name == GenerationMarker {
		return GenerationSending
	}
	return name
}

func sameGeneration(a, b Generation) bool {
	return a.Number == b.Number && maps.Equal(a.Files, b.Files)
}

type GenerationState string

const (
	GenerationUpload   GenerationState = "upload"
	GenerationPending  GenerationState = "pending"
	GenerationAccepted GenerationState = "accepted"
)

// GenerationView is the queue's record for one offered save, read under its
// lock. The queue decides again inside its accepting transaction.
type GenerationView struct {
	FenceLive        bool
	Migration        bool
	MigrationApplied bool
	Floor            int64
	Accepted         *Generation
	Pending          *Generation // For the offered attempt and generation.
}

func (v GenerationView) State(next Generation, migration bool) (GenerationState, error) {
	if !v.FenceLive || migration && !v.Migration && !v.MigrationApplied {
		return "", ErrGenerationStale
	}
	migrating := migration && v.Migration
	if migration && next.Number == 0 && len(next.Files) == 0 {
		switch {
		case v.Accepted != nil || v.Floor > 0:
			return "", ErrGenerationStale
		case migrating:
			return GenerationUpload, nil
		}
		return GenerationAccepted, nil
	}
	if migrating && !preservesLegacy(v.Accepted, next, v.Floor) {
		return "", ErrGenerationStale
	}
	if next.Number <= 0 || next.Files[GenerationMarker].SizeBytes <= 0 {
		return "", ErrGenerationInvalid
	}
	if v.Accepted != nil && next.Number < v.Accepted.Number {
		return "", ErrGenerationStale
	}
	if v.Accepted != nil && next.Number == v.Accepted.Number && !migrating {
		if !sameGeneration(next, *v.Accepted) {
			return "", ErrGenerationConflict
		}
		return GenerationAccepted, nil
	}
	if migration && !migrating {
		return "", ErrGenerationStale
	}
	if v.Pending == nil {
		return GenerationUpload, nil
	}
	if !sameGeneration(next, *v.Pending) {
		return "", ErrGenerationConflict
	}
	return GenerationPending, nil
}

// A conversion embeds the old application directory beneath the accepted
// generation, keeping names and digests, so old commands resume unchanged.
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

// VerifyGeneration checks the marker and every file it names before the
// queue accepts a save. open returns only verified bytes.
func VerifyGeneration(ctx context.Context, expected Generation, open func(context.Context, string, Ref) (*os.File, error)) (float64, error) {
	ref, ok := expected.Files[GenerationMarker]
	if !ok || ref.SizeBytes > maxMarkerBytes {
		return 0, ErrGenerationInvalid
	}
	f, err := open(ctx, GenerationMarker, ref)
	if err != nil {
		return 0, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxMarkerBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return 0, err
	}
	marker, err := DecodeMarker(data)
	if err != nil {
		return 0, err
	}
	if !sameGeneration(expected, marker.Checkpoint.Generation) {
		return 0, ErrGenerationConflict
	}
	for name, ref := range expected.Files {
		if name == GenerationMarker {
			continue
		}
		if f, err = open(ctx, name, ref); err == nil {
			err = f.Close()
		}
		if err != nil {
			return 0, err
		}
	}
	return marker.Checkpoint.SaveSeconds, ctx.Err()
}

// RestoreGeneration fetches a generation into an attempt-private directory,
// its marker last. The caller syncs the directory after acknowledging it.
func RestoreGeneration(ctx context.Context, dir string, expected Generation, fetch func(context.Context, Ref, string) error) error {
	if err := expected.Files.Validate(); err != nil {
		return err
	}
	if _, ok := expected.Files[GenerationMarker]; !ok {
		return ErrGenerationInvalid
	}
	names := slices.DeleteFunc(slices.Sorted(maps.Keys(expected.Files)), func(name string) bool { return name == GenerationMarker })
	for _, name := range append(names, GenerationMarker) {
		if err := fetch(ctx, expected.Files[name], filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	marker, err := ReadMarker(dir)
	if err != nil {
		return err
	}
	if !sameGeneration(marker.Checkpoint.Generation, expected) {
		return ErrGenerationConflict
	}
	return ctx.Err()
}

type CheckpointTransfer struct {
	Dir    string
	Status func(context.Context) (GenerationState, error)
	Offer  func(context.Context) error
}

// Publish offers one generation and acknowledges it to the application only
// once the queue has accepted it.
func (x CheckpointTransfer) Publish(ctx context.Context, generation Generation, migration bool) error {
	state, err := x.Status(ctx)
	if err == nil && state == GenerationUpload {
		if err = x.Offer(ctx); err == nil {
			state, err = x.Status(ctx)
		}
	}
	switch {
	case err != nil:
		return err
	case state == GenerationPending:
		return ErrGenerationPending
	case state != GenerationAccepted:
		return errors.New("file generation acceptance is unconfirmed")
	case generation.Number == 0 && migration:
		return nil
	}
	return WriteGenerationAck(x.Dir, CheckpointProtocol, generation)
}

// SendGeneration sends each file of a generation from dir.
func SendGeneration(ctx context.Context, dir string, generation Generation, send func(context.Context, *os.File, Ref) error) error {
	if err := generation.Files.Validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range slices.Sorted(maps.Keys(generation.Files)) {
		f, err := OpenRegular(root, SentName(name))
		if err != nil {
			return err
		}
		if err := errors.Join(send(ctx, f, generation.Files[name]), f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func WriteGenerationAck(dir, protocol string, generation Generation) error {
	ref, ok := generation.Files[GenerationMarker]
	if !ok {
		return ErrGenerationInvalid
	}
	data, err := json.Marshal(struct {
		Protocol   string `json:"protocol"`
		Generation int64  `json:"generation"`
		Marker     Ref    `json:"marker"`
	}{protocol, generation.Number, ref})
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return writeRecord(root, GenerationAck, data, 0600, true)
}

// LegacyError names the conversion phase that failed. Err may hold private
// paths and is for the local caller only.
type LegacyError struct {
	Phase string
	Err   error
}

func (e *LegacyError) Error() string { return e.Phase + ": " + e.Err.Error() }
func (e *LegacyError) Unwrap() error { return e.Err }

// CaptureLegacy copies a predecessor-layout save into an empty private stage,
// identifying the bytes copied through each opened source file.
func CaptureLegacy(ctx context.Context, source, stage, layout string, jobRoot bool, reserve func(int64) (func(), error)) (_ Generation, err error) {
	phase := "open_source"
	defer func() {
		if err != nil {
			err = &LegacyError{Phase: phase, Err: err}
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
	save := Generation{Number: -1, Files: Manifest{}}
	capture := func(name string, expected *Ref) ([]byte, error) {
		phase = "copy"
		limit := int64(-1)
		if layout == LegacyLocalFirst {
			limit = maxMarkerBytes
		}
		ref, err := copyBetween(ctx, src, dst, name, expected, limit, reserve)
		if err != nil {
			return nil, err
		}
		save.Files[name] = ref
		phase = "validate"
		if layout == LegacyLocalFirst || strings.HasSuffix(name, ".json") {
			return dst.ReadFile(name)
		}
		return nil, nil
	}
	switch layout {
	case LegacyLocalFirst:
		data, err := capture(GenerationMarker, nil)
		if err != nil {
			return Generation{}, err
		}
		var marker struct {
			Protocol   string     `json:"protocol"`
			Checkpoint Generation `json:"myce_checkpoint"`
		}
		if json.Unmarshal(data, &marker) != nil || marker.Protocol != legacyProtocol || marker.Checkpoint.Number <= 0 || len(marker.Checkpoint.Files) != 1 {
			return Generation{}, ErrGenerationInvalid
		}
		name := GenerationDir(marker.Checkpoint.Number) + ".json"
		expected, ok := marker.Checkpoint.Files[name]
		if !ok {
			return Generation{}, ErrGenerationInvalid
		}
		payload, err := capture(name, &expected)
		if err != nil {
			return Generation{}, err
		}
		var value struct {
			Value json.RawMessage `json:"value"`
		}
		number, err := legacyNumber(payload)
		if err != nil || number != marker.Checkpoint.Number || json.Unmarshal(payload, &value) != nil || value.Value == nil {
			return Generation{}, ErrGenerationInvalid
		}
		save.Number = number
	case LegacyImplicit:
		phase = "scan"
		err := fs.WalkDir(src.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			phase = "scan"
			if err == nil {
				err = ctx.Err()
			}
			switch {
			case err != nil:
				return err
			case entry.IsDir() && (name == "output" || strings.HasSuffix(name, ".tmp") ||
				jobRoot && path.Dir(name) == "." && strings.HasPrefix(name, "attempt-")):
				return fs.SkipDir
			case entry.IsDir() || strings.HasSuffix(name, ".tmp"):
				return nil
			case !entry.Type().IsRegular() || !validName(name) || len(save.Files) >= 1024:
				return ErrGenerationInvalid
			}
			data, err := capture(name, nil)
			if err != nil {
				return err
			}
			save.Number = max(save.Number, 0)
			if data != nil {
				number, err := legacyNumber(data)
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
	return save, syncTree(ctx, dst, save.Files)
}

// legacyNumber reads an optional myce_checkpoint.generation from saved JSON.
func legacyNumber(data []byte) (int64, error) {
	var save, meta map[string]json.RawMessage
	var number int64
	if json.Unmarshal(data, &save) != nil || json.Unmarshal(save["myce_checkpoint"], &meta) != nil || meta["generation"] == nil {
		return 0, nil
	}
	if json.Unmarshal(meta["generation"], &number) != nil || number <= 0 {
		return 0, ErrGenerationInvalid
	}
	return number, nil
}

// copyBetween copies one file between roots, opened once for copy and hash.
func copyBetween(ctx context.Context, src, dst *os.Root, name string, expected *Ref, limit int64, reserve func(int64) (func(), error)) (Ref, error) {
	if err := mkdirs(dst, path.Dir(name)); err != nil {
		return Ref{}, err
	}
	f, err := OpenRegular(src, name)
	if err != nil {
		return Ref{}, err
	}
	defer f.Close()
	release := func() {}
	defer func() { release() }()
	return CopyInput(ctx, f, filepath.Join(dst.Name(), name), expected, InputOptions{Admit: func(size int64) error {
		if limit >= 0 && size > limit {
			return ErrGenerationInvalid
		}
		if reserve == nil {
			return nil
		}
		var err error
		release, err = reserve(size)
		if release == nil {
			release = func() {}
		}
		return err
	}})
}

// InstallLegacy publishes a captured save as a generation. The numbered
// folder appears whole, and the previous marker stays current until the
// final rename.
func InstallLegacy(ctx context.Context, dest, captured, layout string, save Generation, number int64) (err error) {
	defer func() {
		if err != nil {
			err = &LegacyError{Phase: "install", Err: err}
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
	// An interrupted install or older worker can leave a numbered folder
	// without a marker; leave it until an accepted save retires it.
	for {
		if _, err := root.Lstat(GenerationDir(number)); errors.Is(err, os.ErrNotExist) {
			break
		} else if err != nil {
			return err
		}
		if number == math.MaxInt64 {
			return ErrGenerationInvalid
		}
		number++
	}
	dir, stage := GenerationDir(number), ".generation-"+rand.Text()+".tmp"
	if err := root.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.RemoveAll(stage)) }()
	if err := os.Rename(captured, filepath.Join(dest, stage, "legacy")); err != nil {
		return err
	}
	if err := syncDir(root, stage); err != nil {
		return err
	}
	var marker Marker
	marker.Protocol = CheckpointProtocol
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
	if err := writeRecord(root, record, data, 0600, true); err != nil {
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

// MaterializeFiles fills a private stage with the named files of source,
// each verified against its identity.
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
		if _, err := copyBetween(ctx, src, dst, name, &ref, -1, nil); err != nil {
			return err
		}
	}
	return syncTree(ctx, dst, files)
}

// syncTree syncs every directory that holds files, deepest first.
func syncTree(ctx context.Context, root *os.Root, files Manifest) error {
	dirs := map[string]bool{".": true}
	for name := range files {
		for dir := filepath.Dir(name); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	for _, dir := range slices.Backward(slices.Sorted(maps.Keys(dirs))) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := syncDir(root, dir); err != nil {
			return err
		}
	}
	return nil
}
