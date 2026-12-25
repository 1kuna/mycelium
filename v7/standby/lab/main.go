//go:build linux || darwin

// Command lab measures and breaks the #1176 standby prototype. It uses the
// real queue, planner and HTTP API with generated data and pretend workers.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

const token = "lab-token-lab-token-lab-token-lab"

func main() {
	log.SetFlags(log.Lmicroseconds)
	if len(os.Args) < 2 {
		log.Fatal("lab gen|node|load|watch|bench|cuts|fuse")
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	must(map[string]func(*flag.FlagSet, []string) error{
		"gen": gen, "node": node, "load": loadMain, "watch": watch, "bench": bench, "cuts": cuts, "fuse": fuseMain, "sh": script,
	}[os.Args[1]](fs, os.Args[2:]))
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func database(dir string) string { return filepath.Join(dir, "queue", "queue.db") }

// copied is a member's own copy of it.
func copied(dir string) string {
	all, err := filepath.Glob(filepath.Join(dir, "queue", store.StandbyDir, "copy-*.db"))
	if err != nil || len(all) != 1 {
		log.Fatalf("copies of the queue in %s: %v %v", dir, all, err)
	}
	return all[0]
}

func openQueue(dir string, member, leaves *dev.StandbyConfig) (*dev.QueueNode, http.Handler, error) {
	start := time.Now()
	o := api.Options{Token: token, Release: "lab"}
	q, err := dev.NewQueue(dev.QueueConfig{DB: database(dir), Clock: contract.SystemClock{}, Retention: 72 * time.Hour, API: o, Standby: member, Leaves: leaves})
	if err != nil {
		return nil, nil, err
	}
	log.Printf("OPENED queue in %s", time.Since(start))
	if os.Getenv("LAB_BREAK") == "door" { // a control: replies don't wait
		return q, api.Handler(q.Queue, q.Blobs, o), nil
	}
	return q, q.Handler, nil
}

// node is one member, or with -plain today's queue.
func node(fs *flag.FlagSet, args []string) error {
	dir, id := fs.String("dir", "", ""), fs.String("id", "n1", "")
	raftAddr, httpAddr := fs.String("raft", "", ""), fs.String("http", "", "")
	seed, plain := fs.Bool("seed", false, "first member"), fs.Bool("plain", false, "")
	silence, trailing := fs.Duration("silence", 2*time.Second, ""), fs.Uint64("trailing", 2048, "")
	leave := fs.Bool("leave", false, "with -plain: end the copies of the other members first")
	fs.Parse(args)
	must(os.MkdirAll(filepath.Dir(database(*dir)), 0o700))
	var handler atomic.Pointer[http.Handler]
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if h := handler.Load(); h != nil {
			(*h).ServeHTTP(w, r)
			return
		}
		w.WriteHeader(http.StatusMisdirectedRequest)
	})
	mux.HandleFunc("/lab/here", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "lab") })
	var member, leaves *dev.StandbyConfig
	if *leave {
		leaves = &dev.StandbyConfig{Config: standby.Config{ID: *id, Listen: *raftAddr}}
	}
	if !*plain {
		member = &dev.StandbyConfig{Config: standby.Config{ID: *id, Listen: *raftAddr, Joins: !*seed, Silence: *silence, Trailing: *trailing}}
		member.Started = func(n *standby.Node) {
			mux.HandleFunc("/lab/add", func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				at := raft.ServerAddress(q.Get("addr"))
				start := time.Now()
				// A copy first, a vote once it is there.
				err := n.Raft.AddNonvoter(raft.ServerID(q.Get("id")), at, 0, 0).Error()
				if err == nil {
					err = caughtUp(q.Get("http"), n.Raft.LastIndex())
				}
				if err == nil {
					err = n.Raft.AddVoter(raft.ServerID(q.Get("id")), at, 0, 0).Error()
				}
				fmt.Fprintf(w, "%v after %s\n", err, time.Since(start))
			})
			mux.HandleFunc("/lab/move", func(w http.ResponseWriter, r *http.Request) {
				start := time.Now()
				err := n.Move(raft.ServerID(r.URL.Query().Get("to")))
				log.Printf("MOVED in %s: %v", time.Since(start), err)
				fmt.Fprintln(w, err)
				if err == nil {
					go func() { time.Sleep(20 * time.Millisecond); os.Exit(8) }()
				}
			})
			mux.HandleFunc("/lab/state", func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"id": *id, "state": n.Raft.State().String(), "applied": n.Raft.AppliedIndex(), "last": n.Raft.LastIndex(),
					"term": n.Raft.CurrentTerm(), "entries": n.Shipped().Commits, "bytes": n.Shipped().Bytes, "packed": n.Shipped().Packed, "stats": n.Raft.Stats()})
			})
		}
	}
	go func() { must(http.ListenAndServe(*httpAddr, mux)) }()
	q, h, err := openQueue(*dir, member, leaves)
	if err != nil {
		return err
	}
	handler.Store(&h)
	err = q.Run(context.Background())
	log.Printf("ENDS %v", err)
	time.AfterFunc(3*time.Second, func() {
		buf := make([]byte, 1<<20)
		log.Fatalf("HANGS\n%s", buf[:runtime.Stack(buf, true)])
	})
	return errors.Join(err, q.Close())
}

func caughtUp(at string, want uint64) error {
	for range 6000 {
		var s struct{ Applied uint64 }
		if resp, err := http.Get("http://" + at + "/lab/state"); err == nil {
			json.NewDecoder(resp.Body).Decode(&s)
			resp.Body.Close()
			if s.Applied >= want {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s never caught up", at)
}

func self(out string, args ...string) *exec.Cmd {
	exe, err := os.Executable()
	must(err)
	c := exec.Command(exe, args...)
	f, err := os.OpenFile(out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	must(err)
	c.Stdout, c.Stderr = f, f
	return c
}

func get(url string) string {
	resp, err := http.Get(url)
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

// script runs a shell script on whatever machine this binary fits.
func script(_ *flag.FlagSet, args []string) error {
	exe, err := os.Executable()
	must(err)
	c := exec.Command("sh", args...)
	c.Env = append(os.Environ(), "LAB="+exe)
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	return c.Run()
}
