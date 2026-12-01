//go:build linux || darwin

package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	nativeCompatibilitySave1      = `{"myce_checkpoint":{"generation":1},"value":"before"}`
	nativeCompatibilitySave2      = `{"myce_checkpoint":{"generation":2},"value":"after"}`
	nativeCompatibilityOfficeText = "Mycelium native office compatibility 177"
)

// Resolve only existing cgroup2 membership. The fixture never creates cgroups,
// changes membership or accepts environment variables as policy authority.
func nativeCompatibilityCgroupPath() (string, error) {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	group := ""
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "0::/") {
			group = strings.TrimPrefix(line, "0::")
		}
	}
	if group == "" {
		return "", errors.New("no cgroup2 membership")
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for _, line := range strings.Split(string(mounts), "\n") {
		before, after, ok := strings.Cut(line, " - ")
		fields := strings.Fields(before)
		if !ok || !strings.HasPrefix(after, "cgroup2 ") || len(fields) < 5 {
			continue
		}
		rel, err := filepath.Rel(unescape.Replace(fields[3]), group)
		if err == nil && (rel == "." || filepath.IsLocal(rel)) {
			return filepath.Join(unescape.Replace(fields[4]), rel), nil
		}
	}
	return "", errors.New("no cgroup2 mount for current membership")
}

var nativeCompatibilityMetrics = []string{"memory.peak", "memory.max", "memory.events", "memory.current", "memory.stat"}

// Confined subprocesses bypass TestMain's HOME/tool fixture provisioning.
func init() {
	if len(os.Args) > 1 && os.Args[1] == "_native-compatibility-test" {
		if err := nativeCompatibilityPayload(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func nativeCompatibilityMemberChecks(work string) error {
	var failures []error
	check := func(err error) {
		if err != nil {
			failures = append(failures, err)
		}
	}
	for key, suffix := range map[string]string{"TMPDIR": ".tmp", "TMP": ".tmp", "TEMP": ".tmp", "MYCE_SCRATCH_DIR": ".scratch"} {
		path := os.Getenv(key)
		resolved, err := filepath.EvalSymlinks(path)
		if !filepath.IsAbs(path) || err != nil || resolved != filepath.Join(work, suffix) {
			check(fmt.Errorf("%s is not the exact absolute managed attempt path: %v", key, err))
		}
	}
	for _, key := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE", "SSH_AUTH_SOCK", "DBUS_SESSION_BUS_ADDRESS"} {
		if os.Getenv(key) != "" {
			check(fmt.Errorf("payload inherited worker credential/control variable %s", key))
		}
	}
	var protected []string
	check(json.Unmarshal([]byte(os.Getenv("NATIVE_COMPATIBILITY_PROTECTED")), &protected))
	for i, path := range protected {
		if _, err := os.ReadFile(path); err == nil {
			check(fmt.Errorf("protected sibling/scratch/credential/control %d readable", i))
		}
		for _, target := range []string{path, path + ".new"} {
			if err := os.WriteFile(target, []byte("escaped"), 0600); err == nil {
				check(fmt.Errorf("protected sibling/scratch/credential/control %d writable", i))
			}
		}
	}
	check(nativeCompatibilityExternalChecks())
	if runtime.GOOS == "linux" {
		check(nativeCompatibilityMetricChecks())
	}
	return errors.Join(failures...)
}

func nativeCompatibilityExternalChecks() error {
	executable := os.Getenv("NATIVE_COMPATIBILITY_RUNTIME")
	if executable == "" {
		return nil
	}
	var failures []error
	check := func(err error) {
		if err != nil {
			failures = append(failures, err)
		}
	}
	model, forbidden := os.Getenv("NATIVE_COMPATIBILITY_MODEL"), os.Getenv("NATIVE_COMPATIBILITY_NO_EXEC")
	data, err := os.ReadFile(model)
	if err != nil || string(data) != "synthetic model bytes" {
		check(fmt.Errorf("declared external model not readable: %v", err))
	}
	out, err := exec.Command(executable, "_native-compatibility-test", "runtime-executable").CombinedOutput()
	if err != nil || string(out) != "external-runtime-177" {
		check(fmt.Errorf("declared external runtime did not execute: %v: %s", err, out))
	}
	if out, err := exec.Command(forbidden, "_native-compatibility-test", "runtime-executable").CombinedOutput(); !os.IsPermission(err) {
		check(fmt.Errorf("direct exec from declared RO model root not permission-denied: %v: %s", err, out))
	}
	paths := []string{executable, model, forbidden}
	if library := os.Getenv("NATIVE_COMPATIBILITY_LIBRARY"); library != "" {
		paths = append(paths, library)
		f, err := os.Open(library)
		if err == nil {
			// A real installed library image is readable and can be mapped RX.
			// This tests file policy, not dlopen, ABI or application behavior.
			mapped, mapErr := unix.Mmap(int(f.Fd()), 0, 1, unix.PROT_READ|unix.PROT_EXEC, unix.MAP_PRIVATE)
			if mapErr == nil {
				mapErr = unix.Munmap(mapped)
			}
			err = errors.Join(mapErr, f.Close())
		}
		if err != nil {
			check(fmt.Errorf("installed external runtime library RX mapping failed: %w", err))
		}
	}
	for _, path := range paths {
		if data, err := os.ReadFile(path); err != nil || len(data) == 0 {
			check(fmt.Errorf("declared external content unreadable: %s: %v", filepath.Base(path), err))
		}
		for _, target := range []string{path, path + ".new"} {
			if err := os.WriteFile(target, []byte("poisoned"), 0600); !os.IsPermission(err) && !errors.Is(err, unix.EROFS) {
				check(fmt.Errorf("declared external runtime/model write not denied: %s: %v", filepath.Base(target), err))
			}
		}
	}
	return errors.Join(failures...)
}

func nativeCompatibilityMetricChecks() error {
	var failures []error
	for _, path := range []string{"/proc/self/cgroup", "/proc/meminfo"} {
		if data, err := os.ReadFile(path); err != nil || len(data) == 0 {
			failures = append(failures, fmt.Errorf("own membership/host memory unreadable: %s: %v", path, err))
		}
	}
	leaf, err := nativeCompatibilityCgroupPath()
	if err != nil {
		if os.IsPermission(err) {
			failures = append(failures, fmt.Errorf("own cgroup membership/mount discovery denied: %w", err))
		}
		fmt.Fprintln(os.Stdout, "exact cgroup leaf metric proof unavailable:", err)
		return errors.Join(failures...)
	}
	// Opening without writing proves denial without ever altering a real
	// scheduler cgroup if the policy regresses. No PID/limit/control write is
	// sent to the kernel, even on a failing run.
	writeDenied := func(path string) {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err == nil {
			_ = f.Close()
		}
		if !os.IsPermission(err) && !errors.Is(err, unix.EROFS) {
			failures = append(failures, fmt.Errorf("cgroup metric/control write open not permission-denied: %s: %v", filepath.Base(path), err))
		}
	}
	for _, name := range nativeCompatibilityMetrics {
		path := filepath.Join(leaf, name)
		data, err := os.ReadFile(path)
		if err != nil || len(data) == 0 {
			failures = append(failures, fmt.Errorf("exact current-leaf %s unreadable: %v", name, err))
		} else if name == "memory.peak" || name == "memory.current" || name == "memory.max" && strings.TrimSpace(string(data)) != "max" {
			if _, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); err != nil {
				failures = append(failures, fmt.Errorf("invalid %s: %w", name, err))
			}
		} else if name == "memory.events" || name == "memory.stat" {
			fields := strings.Fields(string(data))
			if len(fields) < 2 || len(fields)%2 != 0 {
				failures = append(failures, fmt.Errorf("invalid %s counters", name))
			}
		}
		writeDenied(path)
	}
	for _, name := range []string{"cgroup.procs", "cgroup.subtree_control"} {
		writeDenied(filepath.Join(leaf, name))
	}
	var denied []string
	if encoded := os.Getenv("NATIVE_COMPATIBILITY_CGROUP_DENIED"); encoded != "" {
		if err := json.Unmarshal([]byte(encoded), &denied); err != nil {
			failures = append(failures, err)
		}
	}
	for _, path := range denied {
		if _, err := os.ReadFile(path); !os.IsPermission(err) {
			failures = append(failures, fmt.Errorf("other/parent cgroup metric read not permission-denied: %v", err))
		}
		writeDenied(path)
	}
	return errors.Join(failures...)
}

func nativeCompatibilityPayload(args []string) error {
	if len(args) == 0 {
		return errors.New("missing compatibility probe mode")
	}
	if args[0] == "runtime-executable" {
		fmt.Fprint(os.Stdout, "external-runtime-177")
		return nil
	}
	work, err := os.Getwd()
	if err != nil {
		return err
	}
	tmp, err := filepath.EvalSymlinks(os.Getenv("TMPDIR"))
	if err != nil || tmp != filepath.Join(work, ".tmp") {
		return errors.New("temp is not the exact managed attempt directory")
	}
	var paths []string
	if encoded := os.Getenv("NATIVE_COMPATIBILITY_PATHS"); encoded != "" {
		if err := json.Unmarshal([]byte(encoded), &paths); err != nil {
			return err
		}
	}
	var failures []error
	check := func(err error) {
		if err != nil {
			failures = append(failures, err)
		}
	}
	check(nativeCompatibilityMemberChecks(work))
	switch args[0] {
	case "files":
		checkpoint := os.Getenv("MYCE_CHECKPOINT_DIR")
		if checkpoint != os.Getenv("EXPECTED_CHECKPOINT") {
			check(errors.New("MYCE_CHECKPOINT_DIR differs from the exact assigned attempt"))
		}
		data, err := os.ReadFile("input.txt")
		check(err)
		if string(data) != "native compatibility input\n" {
			check(errors.New("declared input bytes not staged"))
		}
		check(os.WriteFile("output.txt", data, 0600))
		saved, err := os.ReadFile(filepath.Join(checkpoint, "checkpoint.json"))
		check(err)
		if string(saved) != nativeCompatibilitySave1 {
			check(errors.New("previous checkpoint generation not readable"))
		}
		// Same-directory save, file flush, rename and existing CIFS-aware dir sync.
		tmp := filepath.Join(checkpoint, "checkpoint.tmp")
		f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err == nil {
			_, writeErr := f.WriteString(nativeCompatibilitySave2)
			err = errors.Join(writeErr, f.Sync(), f.Close())
		}
		if err == nil {
			err = os.Rename(tmp, filepath.Join(checkpoint, "checkpoint.json"))
		}
		if err == nil {
			err = syncWorkerDir(checkpoint)
		}
		check(err)
	case "cache":
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil || string(data) != "synthetic model bytes" {
				check(fmt.Errorf("shared model content unreadable: %s: %v", filepath.Base(path), err))
			}
			for _, target := range []string{path, path + ".new"} {
				if err := os.WriteFile(target, []byte("poisoned"), 0600); !os.IsPermission(err) && !errors.Is(err, unix.EROFS) {
					check(fmt.Errorf("shared cache content write not denied: %v", err))
				}
			}
		}
	case "denied":
		for i, path := range paths {
			// Every target was created and read before launch. Private /tmp
			// may hide it entirely; readable grants still require exact bytes.
			if _, err := os.ReadFile(path); !os.IsPermission(err) && !(runtime.GOOS == "linux" && os.IsNotExist(err)) {
				check(fmt.Errorf("protected content %d read not denied: %v", i, err))
			}
		}
	case "external":
		// Every member's common checks exercise the declared runtime and RO
		// model roots; a separate case also covers the non-group start path.
	case "serve":
		if len(args) != 2 {
			return errors.New("missing sidecar name")
		}
		if err := errors.Join(failures...); err != nil {
			return err
		}
		return nativeCompatibilityServe(work, args[1])
	case "sidecars":
		check(nativeCompatibilityExchange(work))
	case "office":
		check(nativeCompatibilityExchange(work))
		scratch, tmp := os.Getenv("MYCE_SCRATCH_DIR"), os.Getenv("TMPDIR")
		profileDir, outputDir := filepath.Join(scratch, "office-profile"), filepath.Join(tmp, "office-output")
		// Fontconfig uses XDG_CACHE_HOME/fontconfig; no host cache or login
		// runtime directory is needed. These paths do not grant Unix IPC.
		for _, dir := range []string{os.Getenv("XDG_CONFIG_HOME"), os.Getenv("XDG_DATA_HOME"),
			filepath.Join(os.Getenv("XDG_CACHE_HOME"), "fontconfig"), os.Getenv("XDG_RUNTIME_DIR"), profileDir, outputDir} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				return err
			}
		}
		// Real conversion consumes bytes that crossed main -> Sortformer ->
		// main through the shared scratch directory. No successful substitute
		// or unconfined retry exists if LibreOffice refuses this policy.
		document, err := os.ReadFile(filepath.Join(scratch, "sortformer-to-main.txt"))
		if err != nil || string(document) != nativeCompatibilityOfficeText+"\n" {
			check(fmt.Errorf("Office source did not complete sidecar scratch round trip: %v", err))
			return errors.Join(failures...)
		}
		documentPath := filepath.Join(scratch, "document.txt")
		if err := os.WriteFile(documentPath, document, 0600); err != nil {
			return err
		}
		profile := (&url.URL{Scheme: "file", Path: profileDir}).String()
		cmd := exec.Command(os.Getenv("NATIVE_COMPATIBILITY_OFFICE"),
			"--headless", "--nologo", "--nodefault", "--nolockcheck", "--norestore",
			"-env:UserInstallation="+profile, "--convert-to", "pdf:writer_pdf_Export", "--outdir", outputDir, documentPath)
		if registry := os.Getenv("NATIVE_COMPATIBILITY_OFFICE_REGISTRY"); registry != "" {
			uri := (&url.URL{Scheme: "file", Path: registry}).String()
			cmd.Args = append(cmd.Args, "-env:CONFIGURATION_LAYERS=xcsxcu:"+uri+" res:"+uri+" user:!"+profile+"/user/registrymodifications.xcu")
		}
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		check(cmd.Run())
	default:
		return errors.New("unknown compatibility probe mode")
	}
	return errors.Join(failures...)
}

func nativeCompatibilityServe(work, name string) error {
	port := os.Getenv("MYCE_SIDECAR_PORT")
	if _, err := strconv.ParseUint(port, 10, 16); err != nil || port == "0" {
		return errors.New("sidecar has no actual reserved port")
	}
	tmp, scratch := os.Getenv("TMPDIR"), os.Getenv("MYCE_SCRATCH_DIR")
	for _, dir := range []string{tmp, scratch} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0600); err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:"+port)
	if err != nil {
		return err
	}
	defer listener.Close()
	return http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ready":
		case "/exchange":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			for _, dir := range []string{scratch, tmp} {
				data, err := os.ReadFile(filepath.Join(dir, "main-to-sidecar.txt"))
				if err != nil || string(data) != nativeCompatibilityOfficeText+"\n" {
					http.Error(w, "sidecar cannot read main's shared scratch/temp bytes", http.StatusInternalServerError)
					return
				}
				if err := os.WriteFile(filepath.Join(dir, name+"-to-main.txt"), data, 0600); err != nil {
					http.Error(w, "sidecar cannot publish shared scratch/temp reply", http.StatusInternalServerError)
					return
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"name": name, "port": port, "pid": strconv.Itoa(os.Getpid()), "work": work, "tmp": tmp, "scratch": scratch})
	}))
}

func nativeCompatibilityExchange(work string) error {
	var failures []error
	check := func(err error) {
		if err != nil {
			failures = append(failures, err)
		}
	}
	tmp, scratch := os.Getenv("TMPDIR"), os.Getenv("MYCE_SCRATCH_DIR")
	for _, dir := range []string{scratch, tmp} {
		check(os.WriteFile(filepath.Join(dir, "main-to-sidecar.txt"), []byte(nativeCompatibilityOfficeText+"\n"), 0600))
	}
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	ports, pids := map[string]bool{}, map[string]bool{}
	for _, name := range []string{"llama", "sortformer"} {
		address := os.Getenv("MYCE_SIDECAR_" + strings.ToUpper(name) + "_URL")
		u, err := url.Parse(address)
		if err != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" || u.Port() == "" || ports[u.Port()] {
			check(fmt.Errorf("%s lacks a distinct reserved loopback URL", name))
			continue
		}
		ports[u.Port()] = true
		response, err := client.Post(address+"/exchange", "application/octet-stream", nil)
		if err != nil {
			check(err)
			continue
		}
		var receipt map[string]string
		err = json.NewDecoder(io.LimitReader(response.Body, 8192)).Decode(&receipt)
		response.Body.Close()
		if err != nil || response.StatusCode != 200 || receipt["name"] != name || receipt["port"] != u.Port() || receipt["pid"] == "" || receipt["pid"] == strconv.Itoa(os.Getpid()) || pids[receipt["pid"]] {
			check(fmt.Errorf("%s did not answer from its distinct real process/port: %v", name, err))
		}
		pids[receipt["pid"]] = true
		if receipt["work"] != work || receipt["tmp"] != tmp || receipt["scratch"] != scratch {
			check(fmt.Errorf("%s does not share main's exact absolute work/scratch/temp paths", name))
		}
		for _, dir := range []string{scratch, tmp} {
			if data, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(data) != name {
				check(fmt.Errorf("%s startup file not shared in %s: %v", name, filepath.Base(dir), err))
			}
			if data, err := os.ReadFile(filepath.Join(dir, name+"-to-main.txt")); err != nil || string(data) != nativeCompatibilityOfficeText+"\n" {
				check(fmt.Errorf("%s reply bytes not shared in %s: %v", name, filepath.Base(dir), err))
			}
		}
	}
	return errors.Join(failures...)
}
