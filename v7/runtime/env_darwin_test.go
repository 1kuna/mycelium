package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

func TestSharedHostACLHelpers(t *testing.T) {
	if len(os.Args) > 2 && os.Args[len(os.Args)-2] == "--" {
		if bg, err := unix.Getpriority(4, 0); err != nil || bg != 1 {
			t.Fatalf("find child background=%d: %v", bg, err)
		}
		return
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	for recursive, tool := range map[bool]string{false: "/bin/chmod", true: "/usr/bin/find"} {
		if cmd := darwinACLCommand(t.Context(), root, recursive); cmd.Path != tool {
			t.Fatalf("ordinary ACL command: %v", cmd.Args)
		}
		cmd := darwinACLCommand(procenv.WithBackground(t.Context(), true), root, recursive, "-test.run=^TestSharedHostACLHelpers$", "--")
		if cmd.Path != self || len(cmd.Args) < 4 || cmd.Args[1] != procenv.BackgroundArg || cmd.Args[2] != tool {
			t.Fatalf("shared ACL command: %v", cmd.Args)
		}
		if recursive {
			// Substitute a self-reporting child for chmod under the real find.
			index := slices.Index(cmd.Args, "/bin/chmod")
			if index < 0 {
				t.Fatalf("missing chmod: %v", cmd.Args)
			}
			cmd.Args[index] = self
			cmd.Env = []string{}
			if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("PASS")) {
				t.Fatalf("recursive ACL helper: %v: %s", err, out)
			}
		}
	}
}

func TestRecursiveJobACLStaysInsideWorkTree(t *testing.T) {
	work, cache := t.TempDir(), t.TempDir()
	if err := os.Symlink(cache, filepath.Join(work, "node_modules")); err != nil {
		t.Fatal(err)
	}
	account, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	principal := "user:" + account.Username
	if err := darwinACL(t.Context(), cache, principal+" deny write", false); err != nil {
		t.Fatal(err)
	}
	acl := func(path string) []byte {
		t.Helper()
		out, err := exec.Command("/bin/ls", "-lde", path).CombinedOutput()
		if err != nil {
			t.Fatalf("read ACL metadata: %v: %s", err, out)
		}
		return out
	}
	before := acl(cache)
	if err := darwinChmodACLContext(t.Context(), work, true, "+a#", "0", principal+" allow write"); err != nil {
		t.Fatal(err)
	}
	if after := acl(cache); !bytes.Equal(after, before) {
		t.Fatalf("writable work ACL changed the linked cache:\nbefore %s\nafter %s", before, after)
	}
	if !bytes.Contains(acl(work), []byte("allow add_file")) {
		t.Fatal("work directory did not receive its write ACL")
	}
	if err := os.Symlink("missing", filepath.Join(work, "dangling")); err != nil {
		t.Fatal(err)
	}
	if err := darwinACL(t.Context(), work, principal+" allow read,readattr,file_inherit,directory_inherit", true); err != nil {
		t.Fatal(err)
	}
}

func enforcers(*testing.T) map[string]contract.Runner {
	if len(Sandboxes()) == 0 {
		return nil
	}
	return map[string]contract.Runner{"seatbelt": New(Config{})}
}

// procEnv reads a same-user process's arguments and environment
// (KERN_PROCARGS2: argc, the executable path, then argv and envp).
func procEnv(pid int) (argv, env []string, err error) {
	b, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return nil, nil, err
	}
	if len(b) < 4 {
		return nil, nil, fmt.Errorf("procargs2 of %d: short", pid)
	}
	argc := int(binary.LittleEndian.Uint32(b))
	b = b[4:]
	i := bytes.IndexByte(b, 0) // the executable path
	if i < 0 {
		return nil, nil, fmt.Errorf("procargs2 of %d: no path", pid)
	}
	b = bytes.TrimLeft(b[i:], "\x00")
	for _, f := range bytes.Split(b, []byte{0}) {
		if len(argv) < argc {
			argv = append(argv, string(f))
			continue
		}
		if len(f) == 0 {
			break
		}
		env = append(env, string(f))
	}
	return argv, env, nil
}

// Vision's accurate text recognizer failed in plain jobs: CoreFoundation
// resolved the account's /var/empty home and could not create its model cache.
func TestPlainJobFrameworkHomeFollowsJobHome(t *testing.T) {
	p := &plan{Dirs: contract.AttemptDirs{Root: "/attempt", Tmp: "/attempt/tmp"}, Members: []member{
		{Env: []string{"HOME=/Users/worker"}},
		{Env: []string{"PATH=/bin"}},
		{Env: []string{"HOME=/custom"}},
		{Env: []string{"HOME=/Users/worker", "CFFIXED_USER_HOME=/own"}},
	}}
	darwinAdjustJobEnvironment(p, "/Users/worker")
	for i, want := range [][]string{
		{"HOME=/attempt/tmp", "CFFIXED_USER_HOME=/attempt/tmp"},
		{"PATH=/bin", "HOME=/attempt/tmp", "CFFIXED_USER_HOME=/attempt/tmp"},
		{"HOME=/custom", "CFFIXED_USER_HOME=/custom"},
		{"HOME=/attempt/tmp", "CFFIXED_USER_HOME=/own"},
	} {
		if !slices.Equal(p.Members[i].Env, want) {
			t.Fatalf("member %d env = %v, want %v", i, p.Members[i].Env, want)
		}
	}
}

func TestDarwinSimulatorTools(t *testing.T) {
	p := &plan{Dirs: contract.AttemptDirs{Tmp: t.TempDir()}, Members: []member{
		{Env: []string{"PATH=/usr/bin:/bin"}},
		{Env: []string{"PATH=/project:/usr/bin:/bin", "DEVELOPER_DIR=/Xcode & SDK"}},
		{Env: []string{"PATH=/usr/bin", "DEVELOPER_DIR=/Xcode & SDK"}},
	}}
	var prepared []string
	if err := installDarwinSimulatorTools(p, func(dir string) error {
		prepared = append(prepared, dir)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := strings.TrimSuffix(strings.TrimPrefix(p.Members[2].Env[0], "PATH="), ":/usr/bin")
	if filepath.Dir(dir) != p.Dirs.Tmp || p.Members[0].Env[0] != "PATH=/usr/bin:/bin" ||
		p.Members[1].Env[0] != "PATH=/project:"+dir+":/usr/bin:/bin" {
		t.Fatalf("unexpected simulator path: %+v", p.Members)
	}
	if !slices.Equal(prepared, []string{dir}) {
		t.Fatalf("service home prepared for %v, want %s once", prepared, dir)
	}
	if out, err := exec.Command("/usr/bin/plutil", "-lint", filepath.Join(dir, "home.plist")).CombinedOutput(); err != nil {
		t.Fatalf("invalid launch agent: %v %s", err, out)
	}

	// Exercise the installed scripts without starting any host services.
	for _, tool := range []string{"xcodebuild", "xcrun"} {
		path := filepath.Join(dir, tool)
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		fake := strings.NewReplacer("/usr/bin/xcodebuild", "/bin/echo build", "/usr/bin/xcrun", "/bin/echo run", "/bin/launchctl", "/usr/bin/false")
		if err := os.WriteFile(path, []byte(fake.Replace(string(body))), 0700); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want string, args ...string) {
		t.Helper()
		out, err := exec.Command(filepath.Join(dir, args[0]), args[1:]...).CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			t.Fatalf("%q: %v %q, want %q", args, err, out, want)
		}
	}
	check("build -version", "xcodebuild", "-version")
	check("build build -destination platform=macOS", "xcodebuild", "build", "-destination", "platform=macOS")
	check("run clang", "xcrun", "clang")
	metalDir := t.TempDir()
	for _, tool := range []string{"metal", "metallib"} {
		if err := os.WriteFile(filepath.Join(metalDir, tool), nil, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("MYCE_METAL_COMPILER", filepath.Join(metalDir, "metal"))
	t.Setenv("MYCE_METAL_TOOLCHAIN", "com.apple.dt.toolchain.Metal.test")
	t.Setenv("TOOLCHAINS", "com.apple.dt.toolchain.Metal.test")
	fixture, err := os.ReadFile("../author/testdata/xcrun.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Args    []string
		Replace int
	}
	if err := json.Unmarshal(fixture, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if c.Args[0] == "simctl" {
			continue // The simulator wrapper supplies a device set below.
		}
		want := slices.Clone(c.Args)
		if c.Replace >= 0 {
			want[c.Replace] = filepath.Join(metalDir, want[c.Replace])
		}
		check("run "+strings.Join(want, " "), append([]string{"xcrun"}, c.Args...)...)
	}
	t.Setenv("TOOLCHAINS", "XcodeDefault")
	check("run --find metal", "xcrun", "--find", "metal")
	check("run simctl --set custom list", "xcrun", "simctl", "--set", "custom", "list")
	check("build test -DVTSimulatorSetLocation=custom -destination platform=iOS Simulator", "xcodebuild", "test", "-DVTSimulatorSetLocation=custom", "-destination", "platform=iOS Simulator")
	if _, err := os.Stat(filepath.Join(dir, "devices")); !os.IsNotExist(err) {
		t.Fatalf("unexpected device set before simulator use: %v", err)
	}
	check("build build -destination generic/platform=iOS Simulator -DVTSimulatorSetLocation="+dir+"/devices", "xcodebuild", "build", "-destination", "generic/platform=iOS Simulator")
	check("run simctl --set "+dir+"/devices boot Test", "xcrun", "simctl", "boot", "Test")
	const destination = "platform=iOS Simulator,name=iPhone 17"
	check("build test -destination "+destination+" -DVTSimulatorSetLocation="+dir+"/devices", "xcodebuild", "test", "-destination", destination)
}

func TestDarwinSimulatorRetriesOnlyMissingRuntime(t *testing.T) {
	const missing = "Could not find an available runtime for device type 'iPhone 17'"
	for _, tc := range []struct {
		mode   string
		code   int
		trace  string
		output string
	}{
		{"ready", 0, "create\nbuild", ""},
		{"missing", 0, "create\nscan\ncreate\nbuild", ""},
		{"other-error", 145, "create", "Another simulator error"},
		{"scan-failed", 145, "create\nscan", missing},
		{"still-missing", 145, "create\nscan\ncreate", missing},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			dir := t.TempDir()
			stub := filepath.Join(dir, "fake-xcrun")
			fake := `#!/bin/bash
case "$*" in
    "test "*) echo build >> "$TRACE" ;;
    "simctl runtime scan-and-mount")
        echo scan >> "$TRACE"
        [[ $MODE != scan-failed ]] || exit 1
        /usr/bin/touch "$SCANNED"
        ;;
    "simctl --set "*' list devices available') ;;
    "simctl --set "*' create iPhone 17 iPhone 17')
        echo create >> "$TRACE"
        case "$MODE" in
            ready) exit 0 ;;
            missing) [[ -f $SCANNED ]] && exit 0 ;;
            other-error) echo 'Another simulator error' >&2; exit 145 ;;
        esac
        echo "Could not find an available runtime for device type 'iPhone 17'" >&2
        exit 145
        ;;
    *) exit 99 ;;
esac
`
			if err := os.WriteFile(stub, []byte(fake), 0700); err != nil {
				t.Fatal(err)
			}
			wrapper := filepath.Join(dir, "xcodebuild")
			replacer := strings.NewReplacer("/usr/bin/xcrun", "\""+stub+"\"", "/usr/bin/xcodebuild", "\""+stub+"\"")
			if err := os.WriteFile(wrapper, []byte(replacer.Replace(string(simulatorTool))), 0700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(wrapper, "test", "-destination", "platform=iOS Simulator,name=iPhone 17")
			tracePath := filepath.Join(dir, "trace")
			cmd.Env = append(os.Environ(), "MODE="+tc.mode, "SCANNED="+filepath.Join(dir, "scanned"), "TRACE="+tracePath)
			out, err := cmd.CombinedOutput()
			if code := cmd.ProcessState.ExitCode(); code != tc.code || strings.TrimSpace(string(out)) != tc.output {
				t.Fatalf("exit %d (%v), output %q, want %d and %q", code, err, out, tc.code, tc.output)
			}
			trace, err := os.ReadFile(tracePath)
			if err != nil || strings.TrimSpace(string(trace)) != tc.trace {
				t.Fatalf("commands %q (%v), want %q", trace, err, tc.trace)
			}
		})
	}
}

func TestDarwinSimulatorHomeWithAbsoluteToolPath(t *testing.T) {
	p := &plan{Dirs: contract.AttemptDirs{Tmp: t.TempDir()}, Members: []member{
		{Env: []string{"PATH=/project"}},
	}}
	if err := installDarwinSimulatorTools(p, func(string) error {
		t.Fatal("prepared a service home for a job without Xcode")
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Absolute tool paths work even when the job's PATH omits /usr/bin.
	p.Members[0].Env = append(p.Members[0].Env, "DEVELOPER_DIR=/Xcode")
	var dir string
	if err := installDarwinSimulatorTools(p, func(home string) error {
		dir = home
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(dir) != p.Dirs.Tmp || p.Members[0].Env[0] != "PATH=/project" {
		t.Fatalf("home %q or environment %q incorrect", dir, p.Members[0].Env)
	}
}

func TestDarwinSimulatorHomeSlowSetup(t *testing.T) {
	// The bootstrap reply can take longer than the old ten-second cutoff.
	script := `launchctl() {
    case "$*" in
        bootstrap\ *) /bin/sleep 11 ;;
        "print user/$UID/mycelium.simulator") echo 'last exit code = 0' ;;
        "print user/$UID/com.apple.CoreSimulator.CoreSimulatorService")
            echo 'Could not find service' >&2
            return 113 ;;
        *) return 1 ;;
    esac
}
` + strings.ReplaceAll(simulatorHome, "/bin/launchctl", "launchctl")
	if err := runDarwinSimulatorHome(t.Context(), t.TempDir(), script); err != nil {
		t.Fatalf("slow launchctl setup failed: %v", err)
	}
}

func TestDarwinSimulatorHomeFailedSetup(t *testing.T) {
	script := `launchctl() { echo '/private/setup diagnostic' >&2; return 1; }
` + strings.ReplaceAll(simulatorHome, "/bin/launchctl", "launchctl")
	err := runDarwinSimulatorHome(t.Context(), t.TempDir(), script)
	if err == nil {
		t.Fatal("failed launchctl bootstrap reported success")
	}
	st := darwinServiceHomeError{err}.status()
	cause := (exitRecord{Code: st.Code, Fault: st.Fault, Detail: st.Detail, Cause: "/private/setup diagnostic"}).cause()
	if st.Code != 125 || st.Ready || st.Started != nil || cause == nil ||
		cause.Class != "host" || cause.Code != "launch_failed" ||
		cause.Reason != "launchctl bootstrap could not load the macOS job service home agent" {
		t.Fatalf("reported status %+v and cause %+v", st, cause)
	}
}

func TestDarwinSimulatorHomeRetiresOldService(t *testing.T) {
	script := `launchctl() {
    case "$*" in
        bootstrap\ *) ;;
        "print user/$UID/mycelium.simulator")
            /usr/bin/touch "$dir/home-ready"
            echo 'last exit code = 0' ;;
        "print user/$UID/com.apple.CoreSimulator.CoreSimulatorService")
            [[ -f $dir/home-ready ]] || return 1
            if [[ -f $dir/exited ]]; then
                /usr/bin/touch "$dir/exit-observed"
                printf 'service = {\n\tstate = not running\n}\n'
            else
                printf 'service = {\n\tpid = 1234\n}\n'
                if [[ -f $dir/signaled ]]; then /usr/bin/touch "$dir/exited"; fi
            fi ;;
        "kill SIGTERM user/$UID/com.apple.CoreSimulator.CoreSimulatorService")
            /usr/bin/touch "$dir/signaled" ;;
        *) return 1 ;;
    esac
}
` + strings.ReplaceAll(simulatorHome, "/bin/launchctl", "launchctl")
	dir := t.TempDir()
	if err := runDarwinSimulatorHome(t.Context(), dir, script); err != nil {
		t.Fatalf("service home setup failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "exit-observed")); err != nil {
		t.Fatalf("setup returned before the old CoreSimulator service exited: %v", err)
	}
}

func TestDarwinSimulatorHomeStopExceedsAuthorization(t *testing.T) {
	script := `launchctl() {
    case "$*" in
        bootstrap\ *) ;;
        "kill SIGTERM user/$UID/com.apple.CoreSimulator.CoreSimulatorService")
            /usr/bin/touch "$dir/signaled" ;;
        "print user/$UID/mycelium.simulator") echo 'last exit code = 0' ;;
        "print user/$UID/com.apple.CoreSimulator.CoreSimulatorService")
            printf 'service = {\n\tpid = 1234\n}\n' ;;
        *) return 1 ;;
    esac
}
` + strings.ReplaceAll(simulatorHome, "/bin/launchctl", "launchctl")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	dir := t.TempDir()
	err := runDarwinSimulatorHome(ctx, dir, script)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup with an unresponsive CoreSimulator service returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "signaled")); err != nil {
		t.Fatalf("the simulator stop was never requested: %v", err)
	}
	st := darwinServiceHomeError{err}.status()
	cause := (exitRecord{Code: st.Code, Fault: st.Fault, Detail: st.Detail}).cause()
	if cause == nil || cause.Class != "host" || cause.Code != "launch_failed" ||
		cause.DetailCode != detailDarwinHomeTimeout || st.Started != nil {
		t.Fatalf("reported status %+v and cause %+v", st, cause)
	}
}
