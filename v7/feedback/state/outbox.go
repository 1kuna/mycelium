package state

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/feedback"
	"mycelium/v7/localfs"
)

type Outbox struct{ dir string }

func Pending(scope string) (Outbox, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return Outbox{}, err
	}
	return Outbox{filepath.Join(home, ".local", "share", "mycelium", "feedback-outbox", scope)}, nil
}

func (o Outbox) Save(r feedback.Report) error {
	if err := makePrivateDir(o.dir); err != nil {
		return err
	}
	b, _ := json.Marshal(r)
	return writePrivate(o.path(r.ID()), b)
}

func (o Outbox) IDs() ([]string, error) {
	entries, err := os.ReadDir(o.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(entries))
	for _, e := range entries {
		if id, ok := jsonID(e.Name()); ok && e.Type().IsRegular() {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (o Outbox) Read(id string) (feedback.Report, error) {
	var r feedback.Report
	data, err := os.ReadFile(o.path(id))
	if err != nil {
		return r, err
	}
	if json.Unmarshal(data, &r) != nil || r.Validate() != nil || r.ID() != id {
		return feedback.Report{}, errors.New("pending feedback is damaged")
	}
	return r, nil
}

func (o Outbox) Ack(id string) error {
	path := o.path(id)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return localfs.SyncParent(path)
}

func (o Outbox) path(id string) string { return filepath.Join(o.dir, id+".json") }

func jsonID(name string) (string, bool) {
	id, ok := strings.CutSuffix(name, ".json")
	return id, ok && feedback.ValidID(id)
}

func writePrivate(path string, data []byte) error {
	return localfs.PublishTemp(path, ".pending-*", func(f *os.File) error {
		if _, err := f.Write(data); err != nil {
			return err
		}
		return f.Sync()
	}, localfs.RenameDurable)
}
