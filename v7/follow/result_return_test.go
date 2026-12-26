//go:build !windows

package follow

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestGuestResultRequiresFinalMessage(t *testing.T) {
	const payload = "complete guest result"
	source := t.TempDir()
	write(t, filepath.Join(source, "result"), payload)
	var data bytes.Buffer
	if err := ship(source, &data); err != nil {
		t.Fatal(err)
	}
	for name, finish := range map[string]bool{"complete": true, "disconnected": false} {
		t.Run(name, func(t *testing.T) {
			to := t.TempDir()
			b := &back{p: Plan{Disk: filepath.Join(t.TempDir(), "guest"),
				Folders: []folder{{Path: to}}, Collect: []string{"result"}}}
			srv := rpc.NewServer()
			if err := srv.RegisterName("Files", &files{back: b}); err != nil {
				t.Fatal(err)
			}
			server, guest := net.Pipe()
			client := rpc.NewClient(guest)
			defer client.Close()
			served := make(chan struct{})
			go func() {
				defer close(served)
				b.serve(srv, server)
			}()
			if err := client.Call("Files.Put", data.Bytes(), new(bool)); err != nil {
				t.Fatal(err)
			}
			if finish {
				if err := client.Call("Files.Put", []byte(nil), new(bool)); err != nil {
					t.Fatal(err)
				}
			}
			client.Close()
			select {
			case <-served:
			case <-time.After(3 * time.Second):
				t.Fatal("result receiver remained blocked after disconnect")
			}
			got, err := os.ReadFile(filepath.Join(to, "result"))
			if finish && (err != nil || string(got) != payload) {
				t.Errorf("completed result: %q, %v", got, err)
			}
			if !finish && !errors.Is(err, os.ErrNotExist) {
				t.Errorf("interrupted result: %q, %v", got, err)
			}
			if !finish {
				if paths, err := filepath.Glob(b.p.Disk + ".back-*"); err != nil || len(paths) != 0 {
					t.Errorf("staging directory remained after disconnect: %v, %v", paths, err)
				}
			}
		})
	}
}

func TestGuestFailureReceiptOmitsLocalPath(t *testing.T) {
	root := t.TempDir()
	k := &keeper{use: filepath.Join(root, "use")}
	failure := &os.PathError{Op: "open", Path: filepath.Join(root, "generated-plan"), Err: os.ErrNotExist}
	if code := k.fail(failure); code != 125 {
		t.Fatalf("guest failure exit = %d", code)
	}
	data, err := os.ReadFile(k.use)
	if err != nil {
		t.Fatal("missing guest failure receipt")
	}
	var got use
	if err := json.Unmarshal(data, &got); err != nil || got.Cause == nil {
		t.Fatal("invalid guest failure receipt")
	}
	if got.Cause.Code != "guest_failed" || !strings.Contains(got.Cause.Reason, os.ErrNotExist.Error()) {
		t.Fatal("guest failure receipt lost the cause")
	}
	if strings.Contains(got.Cause.Reason, root) {
		t.Fatal("guest failure receipt includes the worker's local path")
	}
}
