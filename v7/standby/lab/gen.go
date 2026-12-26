//go:build linux || darwin

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func hash(r *rand.Rand) string {
	var b [32]byte
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return hex.EncodeToString(b[:])
}

func files(r *rand.Rand, n int) contract.FileManifest {
	m := make(contract.FileManifest, n)
	for i := range n {
		m[fmt.Sprintf("src/package%d/module_%04d.py", i%17, i)] = contract.FileRef{SHA256: hash(r), SizeBytes: int64(r.IntN(200000))}
	}
	return m
}

// gen fills a queue the size of production: finished jobs with their input
// lists, attempts, ledger and logs.
func gen(fs *flag.FlagSet, args []string) error {
	dir, jobs, avg := fs.String("dir", "", ""), fs.Int("jobs", 5600, ""), fs.Int("files", 1500, "largest input list")
	lock := fs.Int("lock", 0, "KB of lock files that every job repeats, base64 included")
	sets := fs.Int("locks", 40, "how many different sets of lock files there are")
	logs := fs.Int("logs", 0, "KB of output per job, beside a few lines")
	fs.Parse(args)
	must(os.MkdirAll(filepath.Dir(database(*dir)), 0o700))
	db, err := store.Open(database(*dir), contract.SystemClock{})
	if err != nil {
		return err
	}
	r, now := rand.New(rand.NewPCG(1, 2)), time.Now().UTC()
	locks := make([]contract.Environment, *sets)
	for i := range locks {
		if *lock > 0 {
			var text strings.Builder
			for text.Len() < *lock*768 {
				fmt.Fprintf(&text, "- conda: https://packages.example/linux-64/package-%s.conda\n  sha256: %s\n", hash(r)[:12], hash(r))
			}
			locks[i] = contract.Environment{Backend: "pixi", Files: map[string][]byte{"pixi.lock": []byte(text.String()[:*lock*768])}}
		}
	}
	for i := 0; i < *jobs; {
		if _, err := db.Write(func(tx *store.Tx) error {
			for range 50 {
				at := now.Add(-time.Duration(r.IntN(6*24*3600)) * time.Second)
				sum := sha256.Sum256([]byte(fmt.Sprint(i)))
				id := hex.EncodeToString(sum[:8])
				j := &store.Job{ID: id, Spec: contract.Spec{Name: "job", Project: fmt.Sprintf("p%d", i%9), Class: "experiment", Priority: "experiment",
					Run: contract.RunSpec{Command: []string{"python", "train.py", fmt.Sprint(i)}}, Files: files(r, r.IntN(*avg)), Environment: locks[i%len(locks)]},
					State: contract.StateSucceeded, Queued: at.Add(-time.Hour), WaitingSince: at.Add(-time.Hour), Revision: 3, Attempt: 1, Starts: 1, FinishedAt: &at,
					Outputs: files(r, r.IntN(8))}
				if err := tx.PutJob(j); err != nil {
					return err
				}
				for range 7 {
					if _, err := tx.Append(store.Logs, store.LogRow{Job: id, Attempt: 1, At: at, Text: hash(r) + hash(r) + hash(r) + "\n"}, id, at.UnixNano()); err != nil {
						return err
					}
				}
				for range *logs / 2 {
					if _, err := tx.Append(store.Logs, store.LogRow{Job: id, Attempt: 1, At: at, Text: strings.Repeat(hash(r)+"\n", 31)}, id, at.UnixNano()); err != nil {
						return err
					}
				}
				for range 4 {
					f := contract.FileRef{SHA256: hash(r), SizeBytes: 1000}
					if err := tx.Put(store.Files, f.SHA256, store.File{OwnedFile: contract.OwnedFile{FileRef: f}, Seen: now}, now.UnixNano()); err != nil {
						return err
					}
				}
				i++
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := db.Close(); err != nil {
		return err
	}
	info, err := os.Stat(database(*dir))
	if err == nil {
		log.Printf("generated %d jobs, %d MB", *jobs, info.Size()/1e6)
	}
	return err
}

// sound opens a member's file as a queue and checks every page and row.
func sound(dir, key string) error {
	// The file has taken every entry, so it can be read as a plain queue. Only
	// the log may write to it, and opening a queue writes.
	raw, err := os.ReadFile(copied(dir))
	if err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(dir, "sound")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	path := filepath.Join(tmp, "queue.db")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		return err
	}
	c, err := store.Take(path)
	if err != nil {
		return err
	}
	raw, err = os.ReadFile(key)
	if err == nil {
		_, err = store.NewSeal(string(raw))
	}
	if err == nil {
		path, err = c.Rewrite(path, nil)
	}
	if err = errors.Join(err, c.Close()); err != nil {
		return err
	}
	if err := os.Rename(path, filepath.Join(tmp, "queue.db")); err != nil {
		return err
	}
	db, err := store.Open(filepath.Join(tmp, "queue.db"), contract.SystemClock{})
	if err != nil {
		return err
	}
	return errors.Join(db.Verify(context.Background()), db.Close())
}
