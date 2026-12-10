package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pelletier/go-toml/v2"
	"mycelium/v7/contract"
)

type reviewStalledBody struct {
	ctx     context.Context
	entered chan struct{}
}

func (b reviewStalledBody) Read([]byte) (int, error) {
	close(b.entered)
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b reviewStalledBody) Close() error { return nil }

func TestPrewarmStopsStalledWheelWhenInstallerExits(t *testing.T) {
	req := uvRecipe(t)
	req.BackgroundRAM = 1 << 30
	req.Recipe.PublicWheelViews = true
	const filename = "numpy-2.0.0-py3-none-any.whl"
	const source = "https://files.pythonhosted.org/packages/" + filename
	const template = "lock-version = '1.0'\ncreated-by = 'uv'\n[[packages]]\nname = 'numpy'\nversion = '2.0.0'\nwheels = [{url = %q, hashes = {sha256 = %q}}]\n"
	bodyStarted, installerExited := make(chan struct{}), make(chan struct{})
	deadline := make(chan bool, 1)
	realTransport := http.DefaultTransport
	defer func() { http.DefaultTransport = realTransport }()
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() == source {
			_, hasDeadline := r.Context().Deadline()
			deadline <- hasDeadline
			return &http.Response{
				StatusCode:    http.StatusOK,
				Body:          reviewStalledBody{ctx: r.Context(), entered: bodyStarted},
				ContentLength: 1 << 20,
			}, nil
		}
		return realTransport.RoundTrip(r)
	})
	runner := &stepRunner{install: func(s contract.ProcessSpec) error {
		switch {
		case slices.Contains(s.Command, "compile"):
			return os.WriteFile(filepath.Join(s.Workdir, wheelPlanFile), []byte(fmt.Sprintf(template, source, strings.Repeat("a", 64))), 0600)
		case slices.Contains(s.Command, "sync"):
			b, err := os.ReadFile(filepath.Join(s.Workdir, wheelPlanFile))
			if err != nil {
				return err
			}
			var plan struct{ Packages []map[string]any }
			if err := toml.Unmarshal(b, &plan); err != nil {
				return err
			}
			url := wheelCandidates(plan.Packages[0])[0].(map[string]any)["url"].(string)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			disconnected := make(chan error, 1)
			go func() {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
				if err != nil {
					disconnected <- err
					return
				}
				resp, err := http.DefaultClient.Do(req)
				if err == nil {
					_, err = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				disconnected <- err
			}()
			select {
			case <-bodyStarted:
			case err := <-disconnected:
				return fmt.Errorf("loopback download ended early: %w", err)
			}
			cancel()
			<-disconnected
			close(installerExited)
			return errors.New("uv timed out reading from the wheel broker")
		}
		return nil
	}}
	cache := New(t.TempDir(), nil, runner, contract.SystemClock{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := cache.Prepare(ctx, req)
		done <- err
	}()
	select {
	case <-installerExited:
	case err := <-done:
		t.Fatalf("prewarm returned before the installer disconnected: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("fixture did not start the wheel fetch")
	}
	if !<-deadline {
		t.Error("the upstream download has no deadline")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected the installer error")
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("the stalled download kept the prewarm alive after uv exited")
		cancel()
		<-done
	}
}

func TestForegroundPrepareDoesNotWaitForPrewarmOwner(t *testing.T) {
	for _, public := range []bool{false, true} {
		t.Run(fmt.Sprintf("public=%v", public), func(t *testing.T) {
			req := uvRecipe(t)
			req.Recipe.PublicWheelViews = public
			entered, unblock := make(chan struct{}), make(chan struct{})
			runner := &stepRunner{install: func(s contract.ProcessSpec) error {
				if s.Background {
					close(entered)
					<-unblock
					return errors.New("end background build")
				}
				return nil
			}}
			cache := New(t.TempDir(), nil, runner, contract.SystemClock{})
			background := req
			background.BackgroundRAM = 1 << 30
			backgroundDone := make(chan error, 1)
			go func() {
				_, err := cache.Prepare(t.Context(), background)
				backgroundDone <- err
			}()
			defer func() {
				close(unblock)
				<-backgroundDone
			}()
			select {
			case <-entered:
			case err := <-backgroundDone:
				backgroundDone <- err
				t.Fatalf("failed to reach prewarm: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("background build did not reach the installer")
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			foregroundDone := make(chan error, 1)
			go func() {
				_, err := cache.Prepare(ctx, req)
				foregroundDone <- err
			}()
			select {
			case err := <-foregroundDone:
				if !errors.Is(err, contract.ErrEnvironmentPrewarming) {
					t.Fatalf("expected an immediate attempt-local fallback, got %v", err)
				}
			case <-ctx.Done():
				t.Fatal("foreground preparation waited on the prewarm's recipe")
			}

			req.PrivateRoot = t.TempDir()
			if act, err := cache.Prepare(t.Context(), req); err != nil || !strings.HasPrefix(act.Dir, req.PrivateRoot) {
				t.Fatalf("attempt-local preparation while prewarm is active: %+v, %v", act, err)
			}
		})
	}
}
