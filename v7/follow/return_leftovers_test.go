//go:build !windows

package follow

import (
	"bytes"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestGuestResultReturnCleansStaging(t *testing.T) {
	for _, completed := range []bool{false, true} {
		name := "disconnected"
		if completed {
			name = "completed"
		}
		t.Run(name, func(t *testing.T) {
			staging := t.TempDir()
			source, destination := t.TempDir(), t.TempDir()
			write(t, filepath.Join(source, "output"), "new")
			write(t, filepath.Join(destination, "output"), "previous")
			var archive bytes.Buffer
			if err := ship(source, &archive); err != nil {
				t.Fatal(err)
			}

			results := &back{p: Plan{Disk: filepath.Join(staging, "disk"),
				Folders: []folder{{Path: destination}}, Collect: []string{"output"}}}
			existing := results.p.Disk + ".back"
			if err := os.Mkdir(existing, 0700); err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(existing, "other-receiver")
			write(t, marker, "other transfer")
			srv := rpc.NewServer()
			if err := srv.RegisterName("Files", &files{back: results}); err != nil {
				t.Fatal(err)
			}
			host, guest := net.Pipe()
			client := rpc.NewClient(guest)
			defer client.Close()
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				results.serve(srv, host)
			}()
			if err := client.Call("Files.Put", archive.Bytes(), new(bool)); err != nil {
				t.Fatal(err)
			}
			want := "previous"
			if completed {
				if err := client.Call("Files.Put", []byte(nil), new(bool)); err != nil {
					t.Fatal(err)
				}
				want = "new"
			}
			client.Close()
			select {
			case <-ended:
			case <-time.After(5 * time.Second):
				t.Fatal("guest results receiver did not stop")
			}

			if paths, err := filepath.Glob(results.p.Disk + ".back-*"); err != nil || len(paths) != 0 {
				t.Errorf("result staging was not removed: %v, %v", paths, err)
			}
			if got, err := os.ReadFile(marker); err != nil || string(got) != "other transfer" {
				t.Errorf("another receiver's staging changed: %q, %v", got, err)
			}
			got, err := os.ReadFile(filepath.Join(destination, "output"))
			if err != nil || string(got) != want {
				t.Errorf("output = %q, %v, want %q", got, err, want)
			}
		})
	}
}
