package author

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

// Smoke is `myce spec check --smoke`: freeze the entry exactly as run
// would, stage its source and inputs in a private temporary folder, build
// its locked environment from the package cache only, and run one command
// (cmd, or the entry's own) there with the network denied. Nothing reaches
// the queue.
func Smoke(ctx context.Context, adapterPath, entry, packageCache string, cmd []string) (err error) {
	p, root, err := readEntry(ctx, adapterPath, entry, nil)
	if err != nil {
		return err
	}
	switch {
	case p.Native != nil:
		return errors.New("local smoke requires a plain-command adapter entry")
	case p.Environment.Name != "" || filepath.IsAbs(p.Environment.LockFile):
		return errors.New("local smoke requires a project-relative environment lock or installed tools")
	case len(p.ModelSnapshots) != 0:
		return errors.New("local smoke requires local inputs; model snapshots are resolved by workers")
	case p.Execution != nil && len(p.Execution.Sidecars) > 0 || len(p.Run.Sidecars) > 0:
		return errors.New("local smoke requires a single command")
	}
	for name, in := range p.SharedInputs {
		if in.Local == "" {
			return fmt.Errorf("shared input %q requires a local file for smoke", name)
		}
	}
	ctx = offline(ctx)
	pl, err := newPlan(ctx, root, p, contract.Overrides{})
	if err != nil {
		return err
	}
	key, err := pl.identify(ctx, "")
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp("", "myce-smoke-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(scratch)) }()
	stage, work := filepath.Join(scratch, "frozen"), filepath.Join(scratch, "work")
	for _, d := range []string{stage, work, filepath.Join(scratch, "tmp"), filepath.Join(scratch, "checkpoint")} {
		if err = os.Mkdir(d, 0700); err != nil {
			return err
		}
	}
	f, err := pl.freeze(ctx, stage, key)
	if err != nil {
		return err
	}
	if err = untar(stage, f.spec.Files, work); err != nil {
		return err
	}
	env := map[string]string{"PATH": os.Getenv("PATH"), "HOME": scratch, "TMPDIR": filepath.Join(scratch, "tmp"),
		"MYCE_CHECKPOINT_DIR": filepath.Join(scratch, "checkpoint"), "MYCE_SCRATCH_DIR": scratch, "MYCE_ATTEMPT": "1"}
	for name, file := range f.uploads {
		switch {
		case strings.HasPrefix(name, "shared/"):
			input := strings.TrimPrefix(name, "shared/")
			path := filepath.Join(stage, file)
			if in := f.spec.SharedInputs[input]; in.Archive != "" {
				if (in.Archive != "tar" && in.Archive != "tar.gz") || in.UnpackedBytes <= 0 {
					return fmt.Errorf("shared input %q needs tar or tar.gz and positive unpacked_bytes", input)
				}
				dir, err := os.MkdirTemp(scratch, "shared-")
				if err != nil {
					return err
				}
				if err := files.UntarFile(ctx, path, dir, in.Archive == "tar.gz", in.UnpackedBytes); err != nil {
					return fmt.Errorf("stage shared input %q: %w", input, err)
				}
				path = dir
			}
			env["MYCE_INPUT_"+strings.ToUpper(input)] = path
		case !contract.SourcePart(strings.TrimPrefix(name, "files/")):
			dest := filepath.Join(work, strings.TrimPrefix(name, "files/"))
			if err = os.MkdirAll(filepath.Dir(dest), 0700); err == nil {
				err = os.Link(filepath.Join(stage, file), dest)
			}
			if err != nil {
				return err
			}
		}
	}
	if e := f.spec.Environment; e.LockFile != "" {
		activation, err := buildOffline(ctx, filepath.Join(scratch, "env"), packageCache, e, env)
		if err != nil {
			return fmt.Errorf("prepare local locked environment: %w", err)
		}
		maps.Copy(env, activation)
	}
	run, dir := f.spec.Run.Command, f.spec.Run.Workdir
	if f.spec.Execution != nil {
		run, dir = f.spec.Execution.Main.Command, f.spec.Execution.Main.Workdir
		maps.Copy(env, f.spec.Execution.Main.Env)
	}
	maps.Copy(env, f.spec.Run.Env)
	if len(cmd) > 0 {
		run = cmd
	}
	delete(env, "MYCE_TOKEN")
	return runOffline(ctx, run, filepath.Join(work, dir), env)
}

func untar(stage string, source contract.FileManifest, dest string) error {
	f, done, err := openSource(stage, source)
	if err != nil {
		return err
	}
	defer done()
	tr := tar.NewReader(f)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		p := filepath.Join(dest, filepath.FromSlash(h.Name))
		if err = os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			return err
		}
		if h.Typeflag == tar.TypeSymlink {
			err = os.Symlink(h.Linkname, p)
		} else {
			var out *os.File
			if out, err = os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(h.Mode)&0777|0600); err == nil {
				_, err = io.Copy(out, tr)
				err = errors.Join(err, out.Close())
			}
		}
		if err != nil {
			return err
		}
	}
}

// buildOffline installs a locked environment from the package cache alone.
func buildOffline(ctx context.Context, dir, cache string, e contract.Environment, base map[string]string) (map[string]string, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	for name, b := range e.Files {
		file := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(file, b, 0600); err != nil {
			return nil, err
		}
	}
	if cache != "" {
		var err error
		if cache, err = filepath.Abs(cache); err != nil {
			return nil, err
		}
	}
	env := maps.Clone(base)
	maps.Copy(env, map[string]string{"UV_OFFLINE": "1", "UV_PYTHON_DOWNLOADS": "never", "UV_CACHE_DIR": filepath.Join(cache, "uv"),
		"UV_PYTHON_INSTALL_DIR": filepath.Join(cache, "python"), "UV_PROJECT_ENVIRONMENT": filepath.Join(dir, "venv"),
		"PIXI_CACHE_DIR": filepath.Join(cache, "pixi"), "npm_config_update_notifier": "false"})
	bin, steps := filepath.Join(dir, "venv", "bin"), [][]string{}
	switch {
	case e.Backend == "pixi":
		bin, steps = filepath.Join(dir, ".pixi", "envs", "default", "bin"), [][]string{{"pixi", "install", "--frozen"}}
	case e.Backend == "npm":
		bin, steps = filepath.Join(dir, "node_modules", ".bin"), [][]string{{"npm", "ci", "--offline", "--cache", filepath.Join(cache, "npm"), "--no-audit", "--no-fund"}}
	case e.Files["uv.lock"] != nil:
		steps = [][]string{{"uv", "sync", "--frozen", "--offline", "--no-dev", "--no-install-project", "--no-editable", "--python", e.Python}}
	default:
		steps = [][]string{{"uv", "venv", "--offline", "--python", e.Python, filepath.Join(dir, "venv")},
			{"uv", "pip", "sync", "--offline", "--python", filepath.Join(bin, "python"), "requirements.txt"}}
	}
	for _, argv := range steps {
		if err := runOffline(ctx, argv, dir, env); err != nil {
			return nil, err
		}
	}
	return map[string]string{"PATH": bin + string(os.PathListSeparator) + base["PATH"], "VIRTUAL_ENV": filepath.Join(dir, "venv")}, nil
}

// runOffline runs argv with the network denied by the kernel: Seatbelt on
// macOS, a network namespace on Linux.
func runOffline(ctx context.Context, argv []string, dir string, env map[string]string) error {
	if len(argv) == 0 {
		return errors.New("local smoke needs a command: myce spec check --smoke FILE -- CMD")
	}
	switch runtime.GOOS {
	case "darwin":
		argv = append([]string{"sandbox-exec", "-p", "(version 1)(allow default)(deny network*)"}, argv...)
	case "linux":
		argv = append([]string{"unshare", "--user", "--map-root-user", "--net"}, argv...)
	default:
		return errors.New("local smoke runs offline on macOS and Linux only")
	}
	if _, err := exec.LookPath(argv[0]); err != nil {
		return fmt.Errorf("local smoke denies the network with %s, which is not installed", argv[0])
	}
	c := exec.CommandContext(ctx, argv[0], argv[1:]...)
	c.Dir, c.Stdout, c.Stderr = dir, os.Stdout, os.Stderr
	for k, v := range env {
		c.Env = append(c.Env, k+"="+v)
	}
	return c.Run()
}
