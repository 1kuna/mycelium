package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// ToolCheck asks for the executables on a single execution lane. A launch
// verifies the bytes again, even when an installer preserved timestamps.
type ToolCheck struct {
	Names  []string
	Verify bool

	activation *ToolActivation // local to the worker, never sent to a guest
}

func (r ToolCheck) WithActivation(activation *ToolActivation) ToolCheck {
	r.activation = activation
	return r
}

type ToolProbe struct {
	mu        sync.Mutex
	files     map[string]toolFile
	sdks      map[string][]compilerSDK
	developer func() string // a Mac's full Xcode developer folder, "" without one
	metal     func(developer string) metalToolchain
}

type compilerSDK struct {
	bin, libraries string
}

type ToolActivation struct {
	metalPath    string
	requireMetal bool
}

func (a ToolActivation) MetalUnavailable() bool {
	if !a.requireMetal {
		return false
	}
	_, err := exec.LookPath(a.metalPath)
	return a.metalPath == "" || err != nil
}

// Native workers can use installed GPU SDKs even when the service starts
// with a minimal PATH. A guest lane supplies its own execution environment.
func NativeToolProbe() ToolProbe {
	if runtime.GOOS == "linux" {
		return linuxToolProbe(
			[]string{os.Getenv("CUDA_HOME"), os.Getenv("CUDA_PATH"), "/usr/local/cuda"},
			[]string{os.Getenv("ONEAPI_ROOT"), "/opt/intel/oneapi"},
		)
	}
	if runtime.GOOS == "darwin" {
		return ToolProbe{
			developer: func() string {
				return xcodeDeveloper("/var/db/xcode_select_link", "/Applications/Xcode.app/Contents/Developer")
			},
			metal: func(developer string) metalToolchain {
				return findMetalToolchain(developer, metalMounts)
			},
		}
	}
	return ToolProbe{}
}

// Every Mac has these in /usr/bin, but there they only start the copy in a
// full Xcode, and fail without one.
var xcodeTools = []string{"actool", "agvtool", "genstrings", "ibtool", "xcodebuild", "xctrace"}

// xcodeDeveloper is the first of the folders that holds a full Xcode: the one
// chosen with xcode-select, or else the usual place. The Command Line Tools
// may stay chosen for everything else on the machine.
func xcodeDeveloper(folders ...string) string {
	for _, dir := range folders {
		dir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			continue
		}
		if _, err := exec.LookPath(filepath.Join(dir, "usr/bin/xcodebuild")); err == nil {
			return dir
		}
	}
	return ""
}

func linuxToolProbe(cuda, intel []string) ToolProbe {
	sdks := make(map[string][]compilerSDK)
	for _, root := range cuda {
		sdks["nvcc"] = append(sdks["nvcc"], compilerSDK{filepath.Join(root, "bin"), filepath.Join(root, "lib64")})
	}
	for _, root := range intel {
		compiler := filepath.Join(root, "compiler/latest")
		libs := joinPath(filepath.Join(compiler, "lib"), filepath.Join(root, "umf/latest/lib"), filepath.Join(root, "tbb/latest/lib"))
		sdks["icpx"] = append(sdks["icpx"], compilerSDK{filepath.Join(compiler, "bin"), libs})
	}
	return ToolProbe{sdks: sdks}
}

func (p *ToolProbe) lookup(name string) (string, compilerSDK) {
	if name == "metal" && p.metal != nil {
		return p.metal(p.developer()).compiler, compilerSDK{}
	}
	path, err := exec.LookPath(name)
	if err == nil {
		if p.xcodeLauncher(name, path) && p.developer() == "" {
			return "", compilerSDK{}
		}
		return path, compilerSDK{}
	}
	if errors.Is(err, exec.ErrNotFound) {
		for _, sdk := range p.sdks[name] {
			if !filepath.IsAbs(sdk.bin) || strings.Contains(sdk.bin, ":") {
				continue
			}
			if path, err := exec.LookPath(filepath.Join(sdk.bin, name)); err == nil {
				return path, sdk
			}
		}
	}
	return "", compilerSDK{}
}

func (p *ToolProbe) xcodeLauncher(name, path string) bool {
	return p.developer != nil && slices.Contains(xcodeTools, name) && filepath.Dir(path) == "/usr/bin"
}

// Activate selects the installed tools for this job. Keep explicit paths
// first and other attempts independent.
func (p *ToolProbe) Activate(job map[string]string, tools []string, hints ...string) ToolActivation {
	var defaultDeveloper string
	for _, name := range slices.Concat(tools, hints) {
		if name == "metal" && p.metal != nil {
			if job["DEVELOPER_DIR"] == "" && slices.Contains(tools, name) {
				defaultDeveloper = p.developer()
				job["DEVELOPER_DIR"] = defaultDeveloper
			}
			continue
		}
		path, sdk := p.lookup(name)
		if p.xcodeLauncher(name, path) && job["DEVELOPER_DIR"] == "" {
			defaultDeveloper = p.developer()
			job["DEVELOPER_DIR"] = defaultDeveloper
		}
		if sdk.bin != "" {
			job["PATH"] = joinPath(job["PATH"], sdk.bin)
			job["LD_LIBRARY_PATH"] = joinPath(job["LD_LIBRARY_PATH"], sdk.libraries)
		}
	}
	if p.metal == nil {
		return ToolActivation{}
	}
	developer := job["DEVELOPER_DIR"]
	if developer != "" && defaultDeveloper == "" {
		if filepath.Ext(developer) == ".app" {
			developer = filepath.Join(developer, "Contents/Developer")
		}
		real, err := filepath.EvalSymlinks(developer)
		if err != nil || real != p.developer() {
			return ToolActivation{} // The job manages its own Xcode and Metal.
		}
	}
	metal := p.metal(developer)
	activation := ToolActivation{metalPath: metal.compiler, requireMetal: slices.Contains(tools, "metal")}
	if metal.compiler == "" {
		return activation
	}
	if activation.requireMetal {
		job["PATH"] = joinPath(job["PATH"], filepath.Dir(metal.compiler))
	}
	if metal.id != "" {
		if job["TOOLCHAINS"] == "" {
			job["TOOLCHAINS"] = metal.id
		}
		job["EXTERNAL_TOOLCHAINS_DIR"] = joinPath(job["EXTERNAL_TOOLCHAINS_DIR"], metal.search)
		job["MYCE_METAL_COMPILER"] = metal.compiler
		job["MYCE_METAL_TOOLCHAIN"] = metal.id
	}
	return activation
}

// HideOtherSYCL keeps an installed SYCL compiler from a job whose locked
// environment has another version of the SYCL runtime and which
// didn't ask for the compiler. A worker started from an oneAPI shell has it on
// PATH. PyTorch's compiler takes the first icpx it finds, and what that builds
// can't share a process with the environment's own runtime. Without it, it
// builds with the headers and libraries the environment has. own is what the
// job set itself.
func HideOtherSYCL(job, own map[string]string, act contract.Activation, tools []string) {
	var locked string
	for _, prefix := range []string{act.Env["CONDA_PREFIX"], act.Env["VIRTUAL_ENV"], act.Dir} {
		if prefix != "" && locked == "" {
			locked = syclRuntime(filepath.Join(prefix, "lib"))
		}
	}
	if locked == "" || slices.Contains(tools, "icpx") {
		return
	}
	other := func(compiler string) bool {
		v := syclRuntime(filepath.Join(compiler, "lib"))
		return v != "" && v != locked
	}
	if root := job["ONEAPI_ROOT"]; own["ONEAPI_ROOT"] == "" && other(filepath.Join(root, "compiler/latest")) {
		delete(job, "ONEAPI_ROOT")
	}
	for _, name := range []string{"PATH", "LIBRARY_PATH"} {
		if own[name] != "" || job[name] == "" {
			continue
		}
		job[name] = joinPath(slices.DeleteFunc(filepath.SplitList(job[name]), func(dir string) bool {
			compiler := filepath.Dir(dir) // bin or lib
			_, err := exec.LookPath(filepath.Join(compiler, "bin/icpx"))
			return err == nil && other(compiler)
		})...)
	}
}

// syclRuntime names the SYCL runtime in a folder by its ABI, as in
// libsycl.so.8, or is "" when there is none.
func syclRuntime(dir string) string {
	files, _ := fs.Glob(os.DirFS(dir), "libsycl.so.*")
	for _, name := range files {
		if strings.Trim(strings.TrimPrefix(name, "libsycl.so."), "0123456789") == "" {
			return name
		}
	}
	return ""
}

// Host programs looked up by GPU compiler drivers.
var hostTools = map[string]string{"nvcc": "g++", "icpx": "ld"}

// A job or locked environment can put a different executable before the
// one in inventory. Never publish that job's PATH as a worker capability.
func (p *ToolProbe) PathConflict(path string, tools []string, activation *ToolActivation) string {
	if runtime.GOOS == "windows" {
		return "" // Windows and WSL resolve each lane separately.
	}
	dirs := filepath.SplitList(path)
	matches := func(name string, optional bool) bool {
		expected := p.verifiedPath(name, activation)
		for _, dir := range dirs {
			if !filepath.IsAbs(dir) {
				return false
			}
			if file, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
				return file == expected
			}
		}
		return optional && expected == ""
	}
	for _, name := range tools {
		if !matches(name, false) {
			return name
		}
		if host := hostTools[name]; host != "" && !matches(host, true) {
			return host
		}
	}
	return ""
}

func (p *ToolProbe) verifiedPath(name string, activation *ToolActivation) string {
	if name == "metal" && activation != nil && activation.requireMetal {
		return activation.metalPath
	}
	path, _ := p.lookup(name)
	return path
}

type toolFile struct {
	info     os.FileInfo
	revision string
}

// Versions never executes the tool or publishes the worker's PATH. A name
// with no revision can run an ordinary command but cannot support a proof.
func (p *ToolProbe) Versions(ctx context.Context, req ToolCheck) map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.files == nil {
		p.files = make(map[string]toolFile)
	}
	found := make(map[string]string)
	for _, name := range req.Names {
		if ctx.Err() != nil {
			break
		}
		if name == "" || name != filepath.Base(name) || filepath.VolumeName(name) != "" {
			continue
		}
		path := p.verifiedPath(name, req.activation)
		if path == "" {
			continue
		}
		found[name] = p.version(ctx, name, path, req.Verify)
	}
	return found
}

func (p *ToolProbe) version(ctx context.Context, name, path string, verify bool) string {
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(path + "\x00"))
	parts := toolParts(name, real)
	if p.xcodeLauncher(name, path) {
		// The launcher is the same under every Xcode.
		dir := p.developer()
		parts = append(parts, filepath.Join(dir, "usr/bin/xcodebuild"), filepath.Join(filepath.Dir(dir), "version.plist"))
	}
	for _, part := range parts {
		sum := p.digest(ctx, part, verify)
		if sum == "" {
			return ""
		}
		h.Write([]byte(part + "\x00" + sum + "\x00"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Compiler drivers can stay byte-identical when a package replaces the
// frontend or linker they invoke. Inspect the conventional installation
// paths without invoking any worker executable on a submitter's behalf.
func toolParts(name, path string) []string {
	files := []string{path}
	if host := hostTools[name]; host != "" {
		if tool, err := exec.LookPath(host); err == nil {
			files = append(files, toolParts(host, tool)...)
		}
	}
	root := filepath.Dir(filepath.Dir(path))
	var patterns []string
	switch name {
	case "cc", "c++", "gcc", "g++", "clang++", "nvcc":
		frontend := "cc1"
		if name == "c++" || name == "g++" || name == "clang++" || name == "nvcc" {
			frontend = "cc1plus"
		}
		for _, dir := range []string{"lib/gcc/*/*/", "libexec/gcc/*/*/"} {
			patterns = append(patterns, dir+frontend, dir+"collect2")
		}
		patterns = append(patterns, "bin/"+frontend, "bin/as", "bin/ld")
		if runtime.GOOS == "darwin" && root == "/usr" {
			// /usr/bin/cc is a system shim shared by many commands.
			developer, err := filepath.EvalSymlinks("/var/db/xcode_select_link")
			if err != nil {
				developer = "/Library/Developer/CommandLineTools"
			}
			root = developer
			patterns = []string{"Toolchains/XcodeDefault.xctoolchain/usr/bin/clang",
				"Toolchains/XcodeDefault.xctoolchain/usr/bin/ld", "usr/bin/clang", "usr/bin/ld"}
		}
		if name == "nvcc" {
			patterns = append(patterns, "bin/nvcc.profile", "bin/cudafe++", "bin/fatbinary", "bin/ptxas",
				"bin/nvlink", "nvvm/bin/cicc", "lib64/libcudart_static.a")
		}
	case "icpx":
		// The clang aliases point at the same frontend. Exclude IDE and
		// formatting tools, and cover the SYCL link and offload stages.
		patterns = []string{"bin/icpx.cfg", "bin/compiler/clang", "bin/compiler/clang-offload-*",
			"bin/compiler/clang-linker-wrapper", "bin/compiler/llvm-offload-binary", "bin/compiler/spirv-to-ir-wrapper",
			"bin/compiler/sycl-post-link", "bin/compiler/llvm-spirv", "bin/compiler/llvm-link",
			"bin/compiler/llvm-foreach", "bin/compiler/file-table-tform", "lib/libsycl*.bc",
			"lib/libsycl.so", "lib/libur_loader.so", "lib/libur_adapter_level_zero*.so"}
	case "go":
		dir := "pkg/tool/" + runtime.GOOS + "_" + runtime.GOARCH + "/"
		patterns = []string{dir + "compile", dir + "link", dir + "asm", dir + "cgo"}
	default:
		return files
	}
	for _, pattern := range patterns {
		matches, _ := fs.Glob(os.DirFS(root), pattern)
		for _, match := range matches {
			files = append(files, filepath.Join(root, match))
		}
	}
	return files
}

func (p *ToolProbe) digest(ctx context.Context, path string, verify bool) string {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return ""
	}
	// Include native change times where available. An installer can
	// restore the old mtime after rewriting a file in place.
	if old, ok := p.files[path]; ok && !verify && os.SameFile(info, old.info) &&
		reflect.DeepEqual(info.Sys(), old.info.Sys()) {
		return old.revision
	}
	sum := fileDigest(ctx, path)
	after, err := os.Stat(path)
	if sum == "" || err != nil || !os.SameFile(info, after) || info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) {
		delete(p.files, path)
		return ""
	}
	p.files[path] = toolFile{after, sum}
	return sum
}

// A worker started by launchd or systemd has the service manager's PATH,
// which rarely holds a user's uv or pixi. A build whose tool is not on PATH
// uses the pinned vendor release instead: fetched once into root/tools,
// checked against its SHA-256, and run by absolute path.

type toolRelease struct{ name, version, url, sha256 string }

const (
	pinnedUVVersion   = "0.9.27"
	pinnedPixiVersion = "0.81.0"
)

// toolChecksums are the archive digests of the pinned uv and Pixi releases.
var toolChecksums = map[string][2]string{
	"darwin/arm64": {"1359538ed8664d172692cf4719ee0933a4a3bfb22fc91b0be1e19e7bdd8f5ef3", "f4e32ea91970d4e11739488817979a5f2c6ebbb9cedb0d6dea74b2b790b272dc"},
	"linux/arm64":  {"a58b3b77a25620ae15ff3587049b755c7cbf3eaa7df187620b3e6c3dbf71daa0", "9f8d2113fe9dc01788a65f5c2acec34fa56b1193461a5c3e9a775d6d2d621bcb"},
	"linux/amd64":  {"8636e693ea0e05f5f4294b161f816c4d8df065267fdb0405cfb84c8e326991fa", "7aa3ec39aecceff9062fa2ed4d42cbaa0bdc25ddea727d048e061cf188d434f6"},
}

// Digests of the uv executables extracted from the verified vendor archives.
var isolatedUVChecksums = map[string]string{
	"darwin/arm64": "3147f4612d9eb6958c1b26990622899c58169c9f7bd56b2bd75e91dad8459d22",
	"linux/arm64":  "878eb4d6f290161c5639afe0a7b515bc70a240ebe156355111c1db55f294d0f0",
	"linux/amd64":  "13b335cfb84d5ec0a649ce071d6eb7c1e81496412caf9646f75434049da9d85c",
}

func pinnedTool(name, goos, arch string) (toolRelease, bool) {
	sums, ok := toolChecksums[goos+"/"+arch]
	machine := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[arch]
	uv, pixi := machine+"-apple-darwin", machine+"-apple-darwin"
	if goos == "linux" {
		uv, pixi = machine+"-unknown-linux-gnu", machine+"-unknown-linux-musl"
	}
	switch {
	case !ok:
		return toolRelease{}, false
	case name == "uv":
		return toolRelease{"uv", pinnedUVVersion, "https://github.com/astral-sh/uv/releases/download/" + pinnedUVVersion + "/uv-" + uv + ".tar.gz", sums[0]}, true
	case name == "pixi":
		return toolRelease{"pixi", pinnedPixiVersion, "https://github.com/prefix-dev/pixi/releases/download/v" + pinnedPixiVersion + "/pixi-" + pixi + ".tar.gz", sums[1]}, true
	}
	return toolRelease{}, false
}

// Redirect targets for tools and wheels can contain signed asset queries.
// Keep the underlying failure without including the redirected URL in logs.
func downloadError(err error) error {
	var failed *url.Error
	if errors.As(err, &failed) && failed.Err != nil {
		// net/http quotes the raw Location header when parsing fails.
		if strings.Contains(failed.Err.Error(), "?") {
			return errors.New("invalid redirect or download URL")
		}
		return failed.Err
	}
	return err
}

// fetchTool downloads a pinned archive. Tests replace it.
var fetchTool = func(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	c := http.Client{CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.URL.Scheme != "https" {
			return errors.New("tool download redirected off HTTPS")
		}
		if slices.ContainsFunc(via, func(previous *http.Request) bool { return previous.URL.String() == r.URL.String() }) {
			return errors.New("tool download returned to an earlier URL before delivering the archive")
		}
		r.Header.Del("Referer")
		return nil
	}}
	res, err := c.Do(req)
	if err != nil {
		return nil, downloadError(err)
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, fmt.Errorf("tool download: HTTP %d", res.StatusCode)
	}
	return res.Body, nil
}

// tool resolves a build step's program: PATH first, then uv's and pixi's
// pinned releases. Any other program must be on PATH.
func (c *Cache) tool(ctx context.Context, name, searchPath string) (string, error) {
	for _, dir := range filepath.SplitList(searchPath) {
		if filepath.IsAbs(dir) {
			if p, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
				return p, nil
			}
		}
	}
	r, ok := pinnedTool(name, runtime.GOOS, runtime.GOARCH)
	if !ok {
		return "", fmt.Errorf("%s is not on the environment build PATH: %w", name, exec.ErrNotFound)
	}
	return c.cachedTool(ctx, r, "", false)
}

func (c *Cache) cachedTool(ctx context.Context, r toolRelease, digest string, noEvict bool) (string, error) {
	unlock, err := c.lockKeyContext(ctx, "tools/"+r.name)
	if err != nil {
		return "", err
	}
	defer unlock()
	dir := filepath.Join(c.root, "tools", r.name+"-"+r.version)
	exe := filepath.Join(dir, r.name)
	if r.name == "uv" && c.buildTools != nil {
		digest = isolatedUVChecksums[runtime.GOOS+"/"+runtime.GOARCH]
	}
	expected := digest
	if expected == "" {
		receipt, _ := os.ReadFile(exe + ".sha256")
		expected = string(receipt)
	}
	if expected != "" && fileDigest(ctx, exe) == expected {
		return exe, nil
	}
	bin, err := c.toolBinary(ctx, r, noEvict)
	if err != nil {
		// HTTP may return the caller's custom cancellation cause. Keep
		// a stopped download out of the installer's failure verdict.
		if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
			return "", ctx.Err()
		}
		return "", err
	}
	sum := sha256.Sum256(bin)
	if digest != "" && hex.EncodeToString(sum[:]) != digest {
		return "", fmt.Errorf("pinned %s executable checksum differs", r.name)
	}
	tmp := exe + ".tmp-" + rand.Text()
	if c.sweep != nil {
		budget, err := localfs.NewWriteBudget(c.root)
		if err != nil {
			return "", err
		}
		if err := budget.Add("tools/version/tool", uint64(len(bin))); err != nil {
			return "", err
		}
		if err := budget.Add("checksum", sha256.Size*2); err != nil {
			return "", err
		}
		hold, err := c.sweep.Reserve(ctx, contract.DiskWrite{Path: tmp, Bytes: budget.Bytes, NoEvict: noEvict})
		if err != nil {
			return "", err
		}
		defer hold.Release()
	}
	defer os.Remove(tmp)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(tmp, bin, 0o700); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, exe); err != nil {
		return "", err
	}
	return exe, os.WriteFile(exe+".sha256", []byte(hex.EncodeToString(sum[:])), 0o600)
}

func (c *Cache) toolBinary(ctx context.Context, r toolRelease, noEvict bool) ([]byte, error) {
	// A private install gets its own copy of the verified worker tool.
	// Keep package downloads and installer state inside the attempt.
	if r.name == "uv" && c.buildTools != nil {
		source, err := c.isolatedUV(ctx, noEvict)
		if err != nil {
			return nil, err
		}
		return os.ReadFile(source.path)
	}
	var body io.ReadCloser
	var err error
	if r.name == "pixi" && c.pixiArchives != nil {
		cache := c.pixiArchives
		archive := directWheel{source: r.url, filename: filepath.Base(r.url), digest: r.sha256, pixi: true}
		key := publicWheelDir + "/" + r.sha256
		cache.hold(key)
		defer cache.Release(key)
		body, err = cache.openDirectWheel(ctx, archive, cache.root, true, cache.wheelRoom(128<<20))
		if err != nil && pixiBypass(ctx, err) {
			c.pixiFallback()
			body, err = fetchTool(ctx, r.url)
		}
	} else {
		body, err = fetchTool(ctx, r.url)
	}
	if err != nil {
		return nil, fmt.Errorf("pinned %s release did not download: %w", r.name, err)
	}
	data, err := io.ReadAll(io.LimitReader(body, 128<<20+1))
	body.Close()
	if err != nil {
		return nil, fmt.Errorf("read pinned %s archive: %w", r.name, err)
	}
	if len(data) > 128<<20 {
		return nil, fmt.Errorf("pinned %s archive is too large", r.name)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != r.sha256 {
		return nil, fmt.Errorf("pinned %s archive checksum differs", r.name)
	}
	bin, err := archiveFile(data, r.name)
	if err != nil {
		return nil, fmt.Errorf("pinned %s archive: %w", r.name, err)
	}
	return bin, nil
}

func fileDigest(ctx context.Context, path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, contextReader{ctx, f}); err != nil {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

// archiveFile returns the one regular file named name in a .tar.gz.
func archiveFile(data []byte, name string) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var out []byte
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if filepath.Base(h.Name) != name {
			continue
		}
		if out != nil || h.Typeflag != tar.TypeReg || h.Size <= 0 || h.Size > 128<<20 {
			return nil, errors.New("no single regular executable")
		}
		if out, err = io.ReadAll(tr); err != nil {
			return nil, err
		}
	}
	if out == nil {
		return nil, errors.New("missing executable")
	}
	return out, nil
}
