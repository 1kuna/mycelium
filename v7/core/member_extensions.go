package core

import (
	"io"
	"sync"

	environment "mycelium/v7/env"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// extensionRows keeps decoded registered extensions by row. A read walks
// the rows and their digests and decodes only rows whose data changed, so
// status and plans no longer decode every recipe file on each call.
type extensionRows struct {
	mu   sync.Mutex
	rows map[int64]extensionRow
}

type extensionRow struct {
	digest [32]byte
	row    store.RegisteredExtension
}

func (c *extensionRows) read(v *paged.View, q *Queue) error {
	seen := map[int64]extensionRow{}
	order := map[string]uint64{}
	err := planRows(v, store.Extensions, func(v *paged.View, n int64) error {
		key := store.Column(store.Extensions, n, "data")
		r, err := v.Seek(key)
		if err == nil && r.Key != key {
			err = io.EOF
		}
		if err != nil {
			return err
		}
		c.mu.Lock()
		e, ok := c.rows[n]
		c.mu.Unlock()
		if !ok || e.digest != r.Digest {
			e = extensionRow{digest: r.Digest}
			if err := readJSON(v, key, &e.row); err != nil {
				return err
			}
			environment.RestoreExtensionFiles(&e.row.Extension)
		}
		seen[n] = e
		x := e.row.Extension
		q.exts[x.Digest] = x
		if e.row.RegistrationOrder >= order[x.Name] {
			order[x.Name] = e.row.RegistrationOrder
			q.latestExt[x.Name] = x.Digest
		}
		return nil
	})
	if err == nil {
		c.mu.Lock()
		c.rows = seen
		c.mu.Unlock()
	}
	return err
}

// digest finds one registered version. The writer calls it for every
// submission, so it must not read each registration's recipe files.
func (c *extensionRows) digest(v *paged.View, name, version string) (string, error) {
	q := queueImage(Config{})
	if err := c.read(v, q); err != nil {
		return "", err
	}
	for _, x := range q.exts {
		if x.Name == name && x.Version == version {
			return x.Digest, nil
		}
	}
	return "", nil
}
