package jobfiles

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	CheckpointProtocol = "checkpoint-local-files-v1"
	GenerationMarker   = "generation.json"
	GenerationAck      = ".myce-accepted.json"
	// GenerationSending holds the exact marker of the generation the worker
	// is publishing. The helper keeps that generation's folder, and the
	// marker is sent from here because the helper may write newer markers
	// to generation.json meanwhile.
	GenerationSending = ".myce-sending.json"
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
)

func DecodeMarker(data []byte) (Marker, error) {
	var marker Marker
	saved := &marker.Checkpoint
	if len(data) > maxMarkerBytes || json.Unmarshal(data, &marker) != nil ||
		marker.Protocol != CheckpointProtocol || saved.Number <= 0 || len(saved.Files) == 0 {
		return Marker{}, ErrGenerationInvalid
	}
	if saved.LegacyLayout != "" && (saved.LegacyNumber == nil ||
		saved.LegacyLayout != "implicit" && saved.LegacyLayout != "local_first") {
		return Marker{}, ErrGenerationInvalid
	}
	if _, err := ValidateManifest(saved.Files); err != nil {
		return Marker{}, errors.Join(ErrGenerationInvalid, err)
	}
	prefix := GenerationDir(saved.Number) + "/"
	for name := range saved.Files {
		if !strings.HasPrefix(name, prefix) {
			return Marker{}, ErrGenerationInvalid
		}
	}
	saved.Files[GenerationMarker] = refForBytes(data)
	return marker, nil
}

// SendingMarker picks the newest generation to publish. It withdraws the
// previous pick first, so the helper retires nothing while the worker picks,
// then records the marker's exact bytes in GenerationSending.
func SendingMarker(dir string) (Marker, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Marker{}, err
	}
	defer root.Close()
	if err := root.Remove(GenerationSending); err != nil && !errors.Is(err, os.ErrNotExist) {
		return Marker{}, err
	}
	file, err := OpenRegular(root, GenerationMarker)
	if err != nil {
		return Marker{}, err
	}
	data, err := readMarker(file)
	if err != nil {
		return Marker{}, err
	}
	marker, err := DecodeMarker(data)
	if err != nil {
		return Marker{}, err
	}
	return marker, replaceRecord(root, GenerationSending, data, false)
}

// SentName is the local file a published generation's file is read from.
func SentName(name string) string {
	if name == GenerationMarker {
		return GenerationSending
	}
	return name
}

func ReadMarker(dir string) (Marker, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Marker{}, err
	}
	defer root.Close()
	file, err := OpenRegular(root, GenerationMarker)
	if err != nil {
		return Marker{}, err
	}
	data, err := readMarker(file)
	if err != nil {
		return Marker{}, err
	}
	return DecodeMarker(data)
}

func readMarker(f *os.File) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(f, maxMarkerBytes+1))
	return data, errors.Join(err, f.Close())
}

func equalGeneration(a, b Generation) bool {
	return a.Number == b.Number && maps.Equal(a.Files, b.Files)
}

type GenerationState string

const (
	GenerationUpload   GenerationState = "upload"
	GenerationPending  GenerationState = "pending"
	GenerationAccepted GenerationState = "accepted"
)

// GenerationView is read under the queue turn. The queue must seek the same
// decision again inside its accepting transaction after checking the bytes.
type GenerationView struct {
	FenceLive        bool
	Migration        bool
	MigrationApplied bool
	Floor            int64
	Accepted         *Generation
	Pending          *Generation // For the offered attempt and generation.
}

func (view GenerationView) State(next Generation, migration bool) (GenerationState, error) {
	if !view.FenceLive || migration && !view.Migration && !view.MigrationApplied {
		return "", ErrGenerationStale
	}
	migrating := migration && view.Migration
	if migration && next.Number == 0 && len(next.Files) == 0 {
		if view.Accepted != nil || view.Floor > 0 {
			return "", ErrGenerationStale
		}
		if migrating {
			return GenerationUpload, nil
		}
		return GenerationAccepted, nil
	}
	if migrating && !preservesLegacy(view.Accepted, next, view.Floor) {
		return "", ErrGenerationStale
	}
	if next.Number <= 0 || next.Files[GenerationMarker].SizeBytes <= 0 {
		return "", ErrGenerationInvalid
	}
	if view.Accepted != nil {
		if next.Number < view.Accepted.Number {
			return "", ErrGenerationStale
		}
		if next.Number == view.Accepted.Number && !migrating {
			if !equalGeneration(next, *view.Accepted) {
				return "", ErrGenerationConflict
			}
			return GenerationAccepted, nil
		}
	}
	if migration && !migrating {
		return "", ErrGenerationStale
	}
	if view.Pending != nil {
		if !equalGeneration(next, *view.Pending) {
			return "", ErrGenerationConflict
		}
		return GenerationPending, nil
	}
	return GenerationUpload, nil
}

// VerifyGeneration checks the marker and each referenced file before the
// queue's acceptance transaction. Open returns only digest-verified bytes.
func VerifyGeneration(ctx context.Context, expected Generation, open func(context.Context, string, Ref) (*os.File, error)) (float64, error) {
	markerRef, ok := expected.Files[GenerationMarker]
	if !ok || markerRef.SizeBytes > maxMarkerBytes {
		return 0, ErrGenerationInvalid
	}
	f, err := open(ctx, GenerationMarker, markerRef)
	if err != nil {
		return 0, err
	}
	data, err := readMarker(f)
	if err != nil {
		return 0, err
	}
	marker, err := DecodeMarker(data)
	if err != nil {
		return 0, err
	}
	if !equalGeneration(expected, marker.Checkpoint.Generation) {
		return 0, ErrGenerationConflict
	}
	for name, ref := range expected.Files {
		if name == GenerationMarker {
			continue
		}
		f, err := open(ctx, name, ref)
		if err != nil {
			return 0, err
		}
		if err := f.Close(); err != nil {
			return 0, err
		}
	}
	return marker.Checkpoint.SaveSeconds, ctx.Err()
}

// RestoreGeneration stages files in an attempt-private directory. The caller
// syncs the staged directory after writing its final acknowledgement.
func RestoreGeneration(ctx context.Context, dir string, expected Generation, fetch func(context.Context, Ref, string) error) error {
	if _, err := ValidateManifest(expected.Files); err != nil {
		return err
	}
	if _, ok := expected.Files[GenerationMarker]; !ok {
		return ErrGenerationInvalid
	}
	names := slices.Sorted(maps.Keys(expected.Files))
	names = append(slices.DeleteFunc(names, func(name string) bool { return name == GenerationMarker }), GenerationMarker)
	for _, name := range names {
		if err := fetch(ctx, expected.Files[name], filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	marker, err := ReadMarker(dir)
	if err != nil {
		return err
	}
	if !equalGeneration(marker.Checkpoint.Generation, expected) {
		return ErrGenerationConflict
	}
	return ctx.Err()
}

func syncGenerationDirectories(ctx context.Context, root *os.Root, files Manifest) error {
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

type CheckpointTransfer struct {
	Dir    string
	Status func(context.Context) (GenerationState, error)
	Offer  func(context.Context) error
}

var ErrGenerationPending = errors.New("file generation is waiting for durable NAS delivery")

// Publish uploads one immutable generation and waits for queue acceptance
// before acknowledging it to the application. The caller supplies an attempt
// whose local save is ready to publish under the running/stop protocol.
func (x CheckpointTransfer) Publish(ctx context.Context, generation Generation, migration bool) error {
	state, err := x.Status(ctx)
	if err != nil {
		return err
	}
	if state == GenerationUpload {
		if err := x.Offer(ctx); err != nil {
			return err
		}
		state, err = x.Status(ctx)
		if err != nil {
			return err
		}
	}
	switch state {
	case GenerationPending:
		return ErrGenerationPending
	case GenerationAccepted:
		if generation.Number == 0 && migration {
			return nil
		}
		return WriteGenerationAck(x.Dir, CheckpointProtocol, generation)
	default:
		return errors.New("file generation acceptance is unconfirmed")
	}
}

func SendGeneration(ctx context.Context, dir string, generation Generation, send func(context.Context, *os.File, Ref) error) error {
	if _, err := ValidateManifest(generation.Files); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range slices.Sorted(maps.Keys(generation.Files)) {
		ref := generation.Files[name]
		f, err := OpenRegular(root, SentName(name))
		if err != nil {
			return err
		}
		if err := errors.Join(send(ctx, f, ref), f.Close()); err != nil {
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
	return writeRecord(root, GenerationAck, data)
}
