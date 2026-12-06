package bytestore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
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

func GenerationDir(n int64) string { return fmt.Sprintf("generation-%d", n) }

var (
	ErrGenerationInvalid  = errors.New("expected a complete local-files generation manifest")
	ErrGenerationConflict = errors.New("accepted checkpoint generation cannot change bytes")
	ErrGenerationStale    = errors.New("checkpoint generation belongs to a stale attempt or precedes the accepted floor")
	ErrGenerationPending  = errors.New("file generation is waiting for durable NAS delivery")
)

// conflicts refuses other unless it is g: the same number naming the same
// files. An accepted generation's bytes never change.
func (g Generation) conflicts(other Generation) error {
	if g.Number != other.Number || !maps.Equal(g.Files, other.Files) {
		return ErrGenerationConflict
	}
	return nil
}

// Embeds reports whether g is old converted: each of old's files, under
// generation-N/legacy/, plus g's marker.
func (g Generation) Embeds(old Generation) bool {
	under := path.Join(GenerationDir(g.Number), "legacy")
	return len(g.Files) == len(old.Files)+1 && !slices.ContainsFunc(slices.Collect(maps.Keys(old.Files)),
		func(name string) bool { return g.Files[path.Join(under, name)] != old.Files[name] })
}

// DecodeMarker checks a marker and adds the marker's own identity to its files.
func DecodeMarker(data []byte) (Marker, error) {
	var m Marker
	c := &m.Checkpoint
	if len(data) > maxMarkerBytes || json.Unmarshal(data, &m) != nil || m.Protocol != CheckpointProtocol || c.Number <= 0 || len(c.Files) == 0 {
		return Marker{}, ErrGenerationInvalid
	}
	switch c.LegacyLayout {
	case "":
	case LegacyImplicit, LegacyLocalFirst:
		if c.LegacyNumber == nil {
			return Marker{}, ErrGenerationInvalid
		}
	default:
		return Marker{}, ErrGenerationInvalid
	}
	if err := c.Files.Validate(); err != nil {
		return Marker{}, errors.Join(ErrGenerationInvalid, err)
	}
	folder := GenerationDir(c.Number) + "/"
	for name := range c.Files {
		if !strings.HasPrefix(name, folder) {
			return Marker{}, ErrGenerationInvalid
		}
	}
	c.Files[GenerationMarker] = RefOf(data)
	return m, nil
}

// markerIn reads and decodes dir's current marker, returning its bytes too.
func markerIn(dir string) (Marker, []byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Marker{}, nil, err
	}
	defer root.Close()
	data, err := readRecord(root, GenerationMarker, maxMarkerBytes+1)
	if err != nil {
		return Marker{}, nil, err
	}
	m, err := DecodeMarker(data)
	return m, data, err
}

func ReadMarker(dir string) (Marker, error) {
	m, _, err := markerIn(dir)
	return m, err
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
	m, data, err := markerIn(dir)
	if err == nil {
		err = writeRecord(root, GenerationSending, data, 0600, false)
	}
	return m, err
}

// sentFrom maps a published file to the local file it is read from.
var sentFrom = map[string]string{GenerationMarker: GenerationSending}

// SentName is the local file a published generation's file is read from.
func SentName(name string) string { return cmp.Or(sentFrom[name], name) }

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

// State decides what the queue does with an offered save: upload it, wait
// for its NAS delivery, or acknowledge what it already accepted.
func (v GenerationView) State(next Generation, migration bool) (GenerationState, error) {
	converting := migration && v.Migration
	if !v.FenceLive || migration && !converting && !v.MigrationApplied {
		return "", ErrGenerationStale
	}
	// An empty conversion offer: the job had no save to convert.
	if migration && next.Number == 0 && len(next.Files) == 0 {
		if v.Accepted != nil || v.Floor > 0 {
			return "", ErrGenerationStale
		}
		if converting {
			return GenerationUpload, nil
		}
		return GenerationAccepted, nil
	}
	if converting && !v.preserves(next) {
		return "", ErrGenerationStale
	}
	if next.Number <= 0 || next.Files[GenerationMarker].SizeBytes <= 0 {
		return "", ErrGenerationInvalid
	}
	if a := v.Accepted; a != nil && next.Number < a.Number {
		return "", ErrGenerationStale
	} else if a != nil && next.Number == a.Number && !converting {
		if err := next.conflicts(*a); err != nil {
			return "", err
		}
		return GenerationAccepted, nil
	}
	switch {
	case migration && !converting:
		return "", ErrGenerationStale
	case v.Pending == nil:
		return GenerationUpload, nil
	}
	if err := next.conflicts(*v.Pending); err != nil {
		return "", err
	}
	return GenerationPending, nil
}

// preserves reports a conversion that keeps the old application files at
// the accepted generation's number, or starts at the floor when none was.
func (v GenerationView) preserves(next Generation) bool {
	if v.Accepted == nil {
		return next.Number >= v.Floor
	}
	return next.Number == max(1, v.Accepted.Number) && next.Embeds(*v.Accepted)
}

// VerifyGeneration checks the marker and every file it names before the
// queue accepts a save. open returns only verified bytes.
func VerifyGeneration(ctx context.Context, expected Generation, open func(context.Context, string, Ref) (*os.File, error)) (float64, error) {
	markerRef, ok := expected.Files[GenerationMarker]
	if !ok || markerRef.SizeBytes > maxMarkerBytes {
		return 0, ErrGenerationInvalid
	}
	// The marker first: a conflicting save is refused before its files are read.
	var saveSeconds float64
	names := slices.DeleteFunc(slices.Sorted(maps.Keys(expected.Files)), func(n string) bool { return n == GenerationMarker })
	for _, name := range append([]string{GenerationMarker}, names...) {
		f, err := open(ctx, name, expected.Files[name])
		if err != nil {
			return 0, err
		}
		if name == GenerationMarker {
			saveSeconds, err = markerMatches(f, expected)
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return 0, err
		}
	}
	return saveSeconds, ctx.Err()
}

func markerMatches(f io.Reader, expected Generation) (float64, error) {
	data, err := io.ReadAll(io.LimitReader(f, maxMarkerBytes+1))
	if err != nil {
		return 0, err
	}
	m, err := DecodeMarker(data)
	if err != nil {
		return 0, err
	}
	if err := m.Checkpoint.conflicts(expected); err != nil {
		return 0, err
	}
	return m.Checkpoint.SaveSeconds, nil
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
	order := slices.SortedFunc(maps.Keys(expected.Files), func(a, b string) int {
		return cmp.Or(cmp.Compare(boolRank(a == GenerationMarker), boolRank(b == GenerationMarker)), strings.Compare(a, b))
	})
	for _, name := range order {
		if err := fetch(ctx, expected.Files[name], filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	m, err := ReadMarker(dir)
	if err == nil {
		err = m.Checkpoint.conflicts(expected)
	}
	return cmp.Or(err, ctx.Err())
}

func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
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

// SendGeneration sends each file of a generation, in name order, from dir.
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
		if err := sendOne(ctx, root, name, generation.Files[name], send); err != nil {
			return err
		}
	}
	return nil
}

func sendOne(ctx context.Context, root *os.Root, name string, ref Ref, send func(context.Context, *os.File, Ref) error) error {
	f, err := OpenRegular(root, SentName(name))
	if err != nil {
		return err
	}
	defer f.Close()
	return send(ctx, f, ref)
}

// WriteGenerationAck records, for the application's helper, the generation
// the queue accepted.
func WriteGenerationAck(dir, protocol string, generation Generation) error {
	marker, ok := generation.Files[GenerationMarker]
	if !ok {
		return ErrGenerationInvalid
	}
	type ack struct {
		Protocol   string `json:"protocol"`
		Generation int64  `json:"generation"`
		Marker     Ref    `json:"marker"`
	}
	data, err := json.Marshal(ack{protocol, generation.Number, marker})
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
	cause
}

func (e *LegacyError) Error() string { return fmt.Sprintf("%s: %v", e.Phase, e.error) }

// LegacyFailure is a conversion failure in phase.
func LegacyFailure(phase string, err error) *LegacyError { return &LegacyError{phase, cause{err}} }

// CaptureLegacy copies a predecessor-layout save into an empty private stage,
// identifying the bytes copied through each opened source file.
func CaptureLegacy(ctx context.Context, source, stage, layout string, jobRoot bool, reserve func(int64) (func(), error)) (_ Generation, err error) {
	phase := "open_source"
	defer func() {
		if err != nil {
			err = LegacyFailure(phase, err)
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

// legacyNumber reads an optional myce_checkpoint.generation from saved JSON;
// a save without one reports zero. Keys match exactly, as earlier releases
// read them: struct decoding would match any letter case.
func legacyNumber(data []byte) (int64, error) {
	member := func(object json.RawMessage, key string) json.RawMessage {
		var members map[string]json.RawMessage
		if json.Unmarshal(object, &members) != nil {
			return nil
		}
		return members[key]
	}
	generation := member(member(data, "myce_checkpoint"), "generation")
	if generation == nil {
		return 0, nil
	}
	var n int64
	if json.Unmarshal(generation, &n) != nil || n <= 0 {
		return 0, ErrGenerationInvalid
	}
	return n, nil
}

// copyBetween copies one file between roots through a single open of the
// source, which is hashed as it is copied.
func copyBetween(ctx context.Context, src, dst *os.Root, name string, expected *Ref, limit int64, reserve func(int64) (func(), error)) (Ref, error) {
	if err := mkdirs(dst, path.Dir(name)); err != nil {
		return Ref{}, err
	}
	in, err := OpenRegular(src, name)
	if err != nil {
		return Ref{}, err
	}
	defer in.Close()
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	admit := func(size int64) error {
		if limit >= 0 && size > limit {
			return ErrGenerationInvalid
		}
		if reserve == nil {
			return nil
		}
		release, err := reserve(size)
		if release != nil {
			releases = append(releases, release)
		}
		return err
	}
	return CopyInput(ctx, in, filepath.Join(dst.Name(), name), expected, InputOptions{Admit: admit})
}

// InstallLegacy publishes a captured save as a generation numbered at least
// number. The numbered folder appears whole, and the previous marker stays
// current until the final rename.
func InstallLegacy(ctx context.Context, dest, captured, layout string, save Generation, number int64) (err error) {
	defer func() {
		if err != nil {
			err = LegacyFailure("install", err)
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
	if number, err = unusedNumber(root, number); err != nil {
		return err
	}
	folder := GenerationDir(number)
	staging := tempName(".generation-") + ".tmp"
	if err := root.Mkdir(staging, 0700); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.RemoveAll(staging)) }()
	if err := os.Rename(captured, filepath.Join(dest, staging, "legacy")); err != nil {
		return err
	}
	if err := syncDir(root, staging); err != nil {
		return err
	}
	data, err := legacyMarker(save, number, layout)
	if err != nil {
		return err
	}
	marker := staging + ".marker.tmp"
	if err := writeRecord(root, marker, data, 0600, true); err != nil {
		return err
	}
	defer root.Remove(marker)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := root.Rename(staging, folder); err != nil {
		return err
	}
	err = syncDir(root, ".")
	if err == nil {
		err = root.Rename(marker, GenerationMarker)
	}
	if err != nil {
		return errors.Join(err, root.RemoveAll(folder))
	}
	return syncDir(root, ".")
}

// unusedNumber skips numbered folders an interrupted install or an older
// worker left without a marker; an accepted save retires them later.
func unusedNumber(root *os.Root, number int64) (int64, error) {
	for {
		_, err := root.Lstat(GenerationDir(number))
		switch {
		case errors.Is(err, os.ErrNotExist):
			return number, nil
		case err != nil:
			return 0, err
		case number == math.MaxInt64:
			return 0, ErrGenerationInvalid
		}
		number++
	}
}

func legacyMarker(save Generation, number int64, layout string) ([]byte, error) {
	var m Marker
	m.Protocol = CheckpointProtocol
	m.Checkpoint.Number = number
	m.Checkpoint.Files = Manifest{}
	for name, ref := range save.Files {
		m.Checkpoint.Files[path.Join(GenerationDir(number), "legacy", name)] = ref
	}
	m.Checkpoint.LegacyNumber, m.Checkpoint.LegacyLayout = &save.Number, layout
	data, err := json.Marshal(m)
	if err == nil && len(data) > maxMarkerBytes {
		err = ErrGenerationInvalid
	}
	return data, err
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
	for _, name := range slices.Sorted(maps.Keys(files)) {
		ref := files[name]
		if _, err := copyBetween(ctx, src, dst, name, &ref, -1, nil); err != nil {
			return err
		}
	}
	return syncTree(ctx, dst, files)
}

// syncTree syncs every directory holding files, deepest first, and the root.
func syncTree(ctx context.Context, root *os.Root, files Manifest) error {
	dirs := []string{"."}
	for name := range files {
		for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
			dirs = append(dirs, dir)
		}
	}
	slices.Sort(dirs)
	for _, dir := range slices.Backward(slices.Compact(dirs)) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := syncDir(root, dir); err != nil {
			return err
		}
	}
	return nil
}
