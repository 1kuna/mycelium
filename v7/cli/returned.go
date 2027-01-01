package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// ran is one run of a command: the job itself, or one of its trials.
type ran struct {
	key string
	job contract.Job
}

func runs(ctx context.Context, c *client.Client, j contract.Job) ([]ran, error) {
	if j.FanOut == nil {
		return []ran{{"", j}}, nil
	}
	var out []ran
	for _, id := range j.FanOut.Children {
		piece, err := c.Job(ctx, id, "")
		if err != nil {
			return nil, err
		}
		if piece.Batch == nil || len(piece.Batch.Pieces) != 1 {
			return nil, fmt.Errorf("piece %s reply does not name its key", id)
		}
		out = append(out, ran{piece.Batch.Pieces[0].Key, piece})
	}
	return out, nil
}

// bringBack fetches the files a command wrote, from failed runs too. They
// land where the command wrote them, or under out. It returns what to tell
// the caller, and nothing for a job that doesn't return files. again puts back
// files that an earlier call already did.
func bringBack(ctx context.Context, c *client.Client, id string, jobs []ran, out string, again bool) (string, error) {
	tmp, err := os.MkdirTemp("", "myce-files-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	archives := map[string]string{}
	recovery := map[string]string{}
	for _, r := range jobs {
		ref, ok := r.job.OutputRefs[author.WrittenFiles]
		command := "myce result " + r.job.ID
		if !ok {
			last := 0
			for attempt := range r.job.KeptFiles {
				last = max(last, attempt)
			}
			if ref, ok = r.job.KeptFiles[last][author.WrittenFiles]; !ok {
				continue
			}
			command += fmt.Sprintf(" --attempt %d", last)
		}
		recovery[r.key] = command + " --out DIR"
		file := filepath.Join(tmp, fmt.Sprintf("%d.tar", len(archives)))
		if err := c.Get(ctx, ref, file); err != nil {
			return "", err
		}
		archives[r.key] = file
	}
	if len(archives) == 0 {
		return "", nil
	}
	collision := func(key string, err error) error {
		return fmt.Errorf("%w. Use %s on a filesystem that distinguishes both names", err, recovery[key])
	}
	var l author.Landed
	if out == "" {
		if l, err = author.Land(ctx, id, archives, again); err != nil {
			var clash *author.ReturnedArchiveCollision
			if errors.As(err, &clash) {
				err = collision(clash.Piece, err)
			}
			return "", err
		}
	} else {
		for key, file := range archives {
			names, left, err := author.Unpack(file, filepath.Join(out, key))
			if errors.Is(err, author.ErrReturnedPathCollision) {
				return "", collision(key, err)
			}
			if err != nil {
				return "", err
			}
			for _, name := range names {
				l.Files = append(l.Files, path.Join(filepath.ToSlash(out), key, name))
			}
			l.Left = append(l.Left, left...)
		}
		slices.Sort(l.Files)
		slices.Sort(l.Left)
		l.Left = slices.Compact(l.Left)
	}
	var parts []string
	if len(l.Files) > 0 {
		parts = append(parts, "Wrote "+shortList(l.Files))
	}
	if len(l.Aside) > 0 {
		why := "the copies here have edits of their own, or come from a later run"
		if len(jobs) > 1 {
			why = "trials wrote different files under one name, or the copies here have edits of their own or come from a later run"
		}
		parts = append(parts, fmt.Sprintf("Kept %s under %s, because %s", shortList(l.Aside), l.Dir, why))
	}
	if len(l.HardLinked) > 0 {
		parts = append(parts, fmt.Sprintf("Kept %s under %s because replacing the local files would break their hard links", shortList(l.HardLinked), l.Dir))
	}
	if len(l.Locked) > 0 {
		parts = append(parts, fmt.Sprintf("Kept %s under %s, because the local file could not be created or replaced", shortList(l.Locked), l.Dir))
	}
	if len(l.Earlier) > 0 {
		parts = append(parts, fmt.Sprintf("%s came back before, so nothing was changed now. For another copy, add --out DIR", shortList(l.Earlier)))
	}
	ignored, notes := returnNotes(l.Left)
	parts = append(parts, notes...)
	if len(ignored) > 0 {
		parts = append(parts, fmt.Sprintf("Stayed on the worker because Git ignores them: %s. To return them on the next run, add --output for each file or folder you want back. Keep the trailing slash for folders", shortList(ignored)))
	}
	return strings.Join(parts, "\n"), nil
}

// Older archives contain only relative ignored paths. Keep size notices out
// of shortList so every omitted file has its own recovery instruction.
func returnNotes(left []string) (ignored, notes []string) {
	for _, name := range left {
		if note, ok := strings.CutPrefix(name, "/myce/"); ok {
			notes = append(notes, note)
		} else {
			ignored = append(ignored, name)
		}
	}
	return ignored, notes
}
