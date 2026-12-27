//go:build linux || darwin

// Command lab measures and breaks the #1176 standby prototype. It uses the
// real queue, planner and HTTP API with generated data and pretend workers.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

const token = "lab-token-lab-token-lab-token-lab"

func main() {
	log.SetFlags(log.Lmicroseconds)
	if len(os.Args) < 2 {
		log.Fatal("lab gen|node|load|watch|terms|once|bench|busy|cuts|restarts|fuse")
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	must(map[string]func(*flag.FlagSet, []string) error{
		"gen": gen, "identity": identity, "node": node, "load": loadMain, "watch": watch, "terms": terms, "once": onceMain, "busy": busy, "bench": bench, "cuts": cuts, "restarts": restarts, "fuse": fuseMain, "sh": script,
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
	httpAddr := fs.String("http", "", "")
	seed, plain := fs.Bool("seed", false, "first member"), fs.Bool("plain", false, "")
	silence, trailing := fs.Duration("silence", 2*time.Second, ""), fs.Uint64("trailing", 2048, "")
	leave := fs.Bool("leave", false, "with -plain: end the copies of the other members first")
	joining, seats := fs.String("joining", "", "where this queue answers with its identity, such as :7332"), fs.String("seats", "", "those addresses of all members")
	identity := fs.String("identity", "", "that identity, which every member has")
	until := fs.String("until", "", "file with the Unix time at which this node ends for good, with status 0")
	fs.Parse(args)
	if *until != "" {
		ends := func() {
			raw, err := os.ReadFile(*until)
			if at, bad := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); err != nil || bad != nil || time.Now().Unix() >= at {
				log.Printf("ENDS: its time is up")
				os.Exit(0)
			}
		}
		ends()
		go func() {
			for range time.Tick(2 * time.Second) {
				ends()
			}
		}()
	}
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
	mux.Handle("/debug/pprof/", http.DefaultServeMux)
	mux.HandleFunc("/lab/here", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "lab") })
	var part *dev.StandbyConfig
	if !*plain || *leave {
		cert, err := tls.LoadX509KeyPair(*identity, *identity)
		if err != nil {
			return err
		}
		all := strings.Split(*seats, ",")
		part = &dev.StandbyConfig{Config: standby.Config{Machine: *id, Joins: !*seed, Silence: *silence, Trailing: *trailing, Identity: &cert},
			Package: contract.SeatPackage{Token: token}, Seats: all}
		if err := part.Joined(*joining); err != nil {
			return err
		}
		if *seed { // a real home has no such list. On one computer it can't do without: the ports differ
			part.Seats = slices.DeleteFunc(slices.Clone(all), func(at string) bool { return strings.HasSuffix(at, part.Package.Joining) })
		}
		if !*leave {
			go works(*dir, *id, contract.Fingerprint(cert.Certificate[0]), all)
		}
	}
	var member, leaves *dev.StandbyConfig
	if *leave {
		leaves = part
	} else if !*plain {
		member = part
	}
	if part != nil {
		part.Started = func(n *standby.Node) {
			// Raft calls the filter as soon as this member wins, before the next term can begin.
			n.Raft.RegisterObserver(raft.NewObserver(nil, false, func(o *raft.Observation) bool {
				if o.Data == raft.Leader {
					line, _ := os.ReadFile(filepath.Join(*dir, "queue", store.StandbyDir, "lineage"))
					log.Printf("LEADS term %d of %s as %s", n.Raft.CurrentTerm(), line, n.ID())
					go os.Stderr.Sync()
				}
				return false
			}))
			mux.HandleFunc("/lab/move", func(w http.ResponseWriter, r *http.Request) {
				start := time.Now()
				var to raft.ServerID
				name := r.URL.Query().Get("to") // any member if it's empty
				for _, s := range n.Servers() {
					if standby.MachineOf(s.ID) == name && s.Suffrage == raft.Voter {
						to = s.ID
					}
				}
				if to == "" && name != "" { // Move would pick another one
					fmt.Fprintln(w, "it has no vote yet")
					return
				}
				err := n.Move(to)
				log.Printf("MOVED in %s: %v", time.Since(start), err)
				fmt.Fprintln(w, err)
				if err == nil {
					go func() { time.Sleep(20 * time.Millisecond); os.Exit(8) }()
				}
			})
			mux.HandleFunc("/lab/state", func(w http.ResponseWriter, r *http.Request) {
				var votes []string
				for _, s := range n.Servers() {
					if s.Suffrage == raft.Voter {
						votes = append(votes, standby.MachineOf(s.ID))
					}
				}
				json.NewEncoder(w).Encode(map[string]any{"report": n.Report(), "id": *id, "self": n.ID(), "servers": n.Servers(), "votes": votes, "state": n.Raft.State().String(), "applied": n.Raft.AppliedIndex(), "last": n.Raft.LastIndex(),
					"term": n.Raft.CurrentTerm(), "entries": n.Shipped().Commits, "bytes": n.Shipped().Bytes, "stats": n.Raft.Stats()})
			})
		}
	}
	go func() { must(http.ListenAndServe(*httpAddr, mux)) }()
	q, h, err := openQueue(*dir, member, leaves)
	if err != nil {
		return err
	}
	handler.Store(&h)
	if part != nil {
		l, err := net.Listen("tcp", *joining)
		if err != nil {
			return err
		}
		go func() {
			must(http.Serve(tls.NewListener(l, &tls.Config{Certificates: []tls.Certificate{*part.Identity}}), h))
		}()
	}
	q.Serving()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	err = q.Run(ctx)
	if ctx.Err() != nil {
		q.HandOver()
	}
	log.Printf("ENDS %v", err)
	time.AfterFunc(3*time.Second, func() {
		buf := make([]byte, 1<<20)
		log.Fatalf("HANGS\n%s", buf[:runtime.Stack(buf, true)])
	})
	return errors.Join(err, q.Close())
}

// works is the member's worker. It takes no jobs, asks whether to hold a copy,
// and removes the one here when told to.
func works(dir, id, pin string, seats []string) {
	t := contract.PinnedTransport(pin)
	client.ToSeats(t, func(string) []string { return seats }, nil)
	c, err := client.New(client.Config{Queue: "https://queue", Token: token, HTTP: &http.Client{Transport: t}, RetryOutput: io.Discard})
	must(err)
	inv := contract.Inventory{Kind: contract.MachineKind{OS: runtime.GOOS, Arch: runtime.GOARCH, Platforms: []string{"cpu"}}, LogicalCPUs: 1, RAMBytes: 1 << 30, Fingerprint: "fp"}
	for ; ; time.Sleep(standby.ReportEvery) {
		ctx, cancel := context.WithTimeout(context.Background(), standby.AskEvery)
		var fs syscall.Statfs_t
		err := syscall.Statfs(dir, &fs)
		free := fs.Bavail * uint64(fs.Bsize)
		in := contract.Checkin{Machine: id, Session: id + "-lab", Inventory: &inv, Attempts: []contract.AttemptReport{},
			Sample: contract.Sample{At: time.Now(), DiskAt: time.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes}}, Disk: []contract.DiskVolume{{StateRoot: true, FreeBytes: free}}}}
		if err == nil {
			_, err = c.Checkin(ctx, in)
		}
		var out contract.SeatAnswer
		if err == nil {
			err = c.Call(ctx, http.MethodPost, strings.TrimPrefix(contract.RouteSeatAsk, "POST "), contract.SeatAsk{Machine: id, Holds: true, Now: time.Now()}, &out)
		}
		cancel()
		if err != nil {
			log.Printf("ASKS %v", err)
		}
		if out.End {
			log.Printf("LEAVES")
			gone := dir + "/gone"
			must(errors.Join(os.RemoveAll(gone), os.Rename(filepath.Dir(database(dir)), gone), os.RemoveAll(gone)))
			os.Exit(9)
		}
	}
}

// identity makes the certificate that every member shows the others.
func identity(fs *flag.FlagSet, args []string) error {
	out := fs.String("out", "", "")
	fs.Parse(args)
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(90 * 24 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, c, c, public, key)
	if err != nil {
		return err
	}
	secret, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	return os.WriteFile(*out, append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: secret})...), 0o600)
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
