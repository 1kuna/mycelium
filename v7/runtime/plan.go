//go:build darwin || linux

package runtime

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// plan is everything the supervisor and launcher need, written to the
// attempt root before the supervisor starts. Adopt reads it back.
type plan struct {
	goCacheSeeded  bool   // set by the macOS launcher after checking its private clone
	ExternalEngine bool   `json:"external_engine,omitempty"`
	EngineDir      string `json:"engine_dir,omitempty"`

	Ref         contract.AttemptRef  `json:"ref"`
	Dirs        contract.AttemptDirs `json:"dirs"`
	Members     []member             `json:"members"` // sidecars in start order, then main (last)
	Devices     []contract.Device    `json:"devices,omitempty"`
	Eval        *contract.EvalInputs `json:"eval,omitempty"`
	OOMScoreAdj int                  `json:"oom_score_adj,omitempty"`
	MemoryLimit uint64               `json:"memory_limit,omitempty"`
	Cores       float64              `json:"cores"`
	Background  bool                 `json:"background,omitempty"`
	Production  bool                 `json:"production,omitempty"`
	Share       int                  `json:"share,omitempty"`
	PrivateData bool                 `json:"private_data,omitempty"` // worker owns deletion, including temporary layers
	KernelGroup bool                 `json:"kernel_group,omitempty"` // the worker owns a cgroup across supervisor exit
	TestScratch string               `json:"test_scratch,omitempty"`
	// LogStart is where this tree's output begins in the root's log, which
	// earlier trees started in the same root (an environment build's steps)
	// appended to first.
	LogStart        int64                         `json:"log_start,omitempty"`
	DiscardOutput   bool                          `json:"discard_output,omitempty"`
	StreamLogsOnly  bool                          `json:"stream_logs_only,omitempty"`
	Policy          policy                        `json:"policy"`
	Overlay         *contract.EnvironmentOverlay  `json:"environment_overlay,omitempty"`
	SidecarOverlays []contract.EnvironmentOverlay `json:"sidecar_overlays,omitempty"`
	// VolatileOverlays are the attempt's TMPDIR and MYCE_SCRATCH_DIR. They
	// use a detached volatile mount in the launch namespace and are omitted
	// when the host cannot prepare one.
	VolatileOverlays []contract.EnvironmentOverlay `json:"volatile_overlays,omitempty"`
	Exe              string                        `json:"exe"`
	PreparedOverlays bool                          `json:"prepared_overlays,omitempty"` // supervisor inherits mount and lease FDs
	GPUServer        string                        `json:"gpu_server,omitempty"`        // the folder of the GPU server in this tree
}

func (p *plan) spoolsLogs() bool {
	return !p.DiscardOutput && !p.StreamLogsOnly && !p.Policy.IsolatedBuild
}

func (p *plan) needsAttachment() bool { return p.PreparedOverlays || len(p.Policy.ImageCopies) > 0 }

func (p *plan) overlays() []contract.EnvironmentOverlay {
	if p.Overlay == nil {
		return p.SidecarOverlays
	}
	return append([]contract.EnvironmentOverlay{*p.Overlay}, p.SidecarOverlays...)
}

func (p *plan) launchOverlays() []contract.EnvironmentOverlay {
	return append(p.overlays(), p.VolatileOverlays...)
}

type member struct {
	Name         string        `json:"name,omitempty"` // "" is main
	Argv         []string      `json:"argv"`
	Env          []string      `json:"env"`
	Dir          string        `json:"dir"`
	Ready        string        `json:"ready,omitempty"` // readiness URL
	ReadyTimeout time.Duration `json:"ready_timeout,omitempty"`
}

// policy is the one confinement description every platform enforces.
type policy struct {
	Sandbox           bool     `json:"sandbox"`
	IsolatedBuild     bool     `json:"isolated_build,omitempty"`
	PlainPayload      bool     `json:"plain_payload,omitempty"`
	InputPaths        []string `json:"input_paths,omitempty"`
	Network           bool     `json:"network"`
	Write             []string `json:"write"`                         // the attempt's own directories
	Read              []string `json:"read,omitempty"`                // sandbox only: readable and executable roots
	ReadOnly          []string `json:"read_only,omitempty"`           // read-only even for plain commands
	ManagedReadOnly   []string `json:"managed_read_only,omitempty"`   // worker-owned cache roots shared across attempts
	PrivateWheelCache string   `json:"private_wheel_cache,omitempty"` // mask before exposing a selected overlay or launch copy
	ImageCopies       []string `json:"image_copies,omitempty"`
	Hide              []string `json:"hide,omitempty"` // never readable, whatever else is granted
	Ports             []int    `json:"ports,omitempty"`

	// Set by the host when it admits the plan.
	Enforcer  string   `json:"enforcer,omitempty"`   // seatbelt | bwrap | landlock
	Tool      string   `json:"tool,omitempty"`       // the confiner's absolute path, never looked up on the job's PATH
	Nodes     []string `json:"nodes,omitempty"`      // sandbox: the attempt's device nodes
	Shm       []string `json:"shm,omitempty"`        // bwrap, plain commands: what gives them their own /dev/shm; none: the machine's
	Mark      string   `json:"mark,omitempty"`       // seatbelt: the global name only this attempt's profile denies
	Home      string   `json:"home,omitempty"`       // Seatbelt sandbox: the worker user's home, which the supervisor's empty environment does not name
	StateRoot string   `json:"state_root,omitempty"` // protect eval receipts even for disposable workers outside the home directory
	JobUser   string   `json:"job_user,omitempty"`   // Darwin plain-job account, exclusive to this process tree
	JobUID    uint32   `json:"job_uid,omitempty"`
	JobLease  string   `json:"job_lease,omitempty"`
}

func (p *plan) hasDevice(platform string) bool {
	return slices.ContainsFunc(p.Devices, func(d contract.Device) bool { return d.Platform == platform })
}

func (p *plan) readsCUDAProcesses() bool {
	return slices.ContainsFunc(p.Devices, func(d contract.Device) bool { return d.Platform == "cuda" && !d.Guest })
}

func (p *plan) main() member { return p.Members[len(p.Members)-1] }

// secretEnv never reaches any process of an attempt.
var secretEnv = []string{contract.EnvToken, contract.EnvQueue, contract.EnvJoin}

// buildPlan turns a ProcessSpec into a plan. renumber is true when the host
// binds only the attempt's device nodes, so the job's view of its cards
// starts at ordinal 0.
func buildPlan(s contract.ProcessSpec, cfg Config, exe string, renumber func(sandbox bool) bool) (*plan, error) {
	if len(s.Command) == 0 || s.Command[0] == "" {
		return nil, fmt.Errorf("runtime: empty command")
	}
	var sandbox bool
	switch s.Isolation {
	case "", "unsandboxed":
	case "sandboxed", "ci":
		sandbox = true
	default:
		return nil, fmt.Errorf("runtime: unknown isolation %q", s.Isolation)
	}
	sandbox = sandbox || s.IsolatedBuild
	workdir := s.Workdir
	if workdir == "" {
		workdir = s.Dirs.Work
	} else if !filepath.IsAbs(workdir) {
		workdir = filepath.Join(s.Dirs.Work, workdir)
	}
	if !within(s.Dirs.Root, workdir) {
		return nil, fmt.Errorf("runtime: workdir outside the attempt folder")
	}

	base := map[string]string{}
	for k, v := range s.Env {
		base[k] = v
	}
	if base["TMPDIR"] == "" {
		base["TMPDIR"] = s.Dirs.Tmp
	}
	if sandbox {
		base["HOME"] = s.Dirs.Tmp // the real home is not visible inside the sandbox
	}
	for k, v := range deviceEnv(s.Devices, renumber(sandbox)) {
		base[k] = v
	}

	// Sidecar ports and the variables every member sees.
	ports := map[string]int{}
	urls := map[string]string{}
	var policyPorts []int
	for _, sc := range s.Sidecars {
		if sc.Name == "" || len(sc.Command) == 0 {
			return nil, fmt.Errorf("runtime: sidecar needs a name and a command")
		}
		if sc.Port == nil {
			if sc.Readiness != nil {
				return nil, fmt.Errorf("runtime: sidecar %s has readiness but no port", sc.Name)
			}
			continue
		}
		port := *sc.Port
		if port == 0 {
			var err error
			if port, err = freePort(); err != nil {
				return nil, fmt.Errorf("runtime: sidecar port: %w", err)
			}
		}
		ports[sc.Name] = port
		urls[sc.Name] = "http://127.0.0.1:" + strconv.Itoa(port)
		key := contract.EnvSidecarPrefix + sidecarKey(sc.Name)
		base[key+"_PORT"] = strconv.Itoa(port)
		base[key+"_URL"] = urls[sc.Name]
		policyPorts = append(policyPorts, port)
	}
	expand := func(v string, own int) string {
		if own > 0 {
			v = strings.ReplaceAll(v, "{port}", strconv.Itoa(own))
		}
		for name, url := range urls {
			v = strings.ReplaceAll(v, "{sidecars."+name+".url}", url)
		}
		return v
	}
	envList := func(m map[string]string, own int) []string {
		for _, k := range secretEnv {
			delete(m, k)
		}
		out := make([]string, 0, len(m))
		for k, v := range m {
			out = append(out, k+"="+expand(v, own))
		}
		sort.Strings(out)
		return out
	}
	argv := func(args []string, own int) []string {
		out := make([]string, len(args))
		for i, a := range args {
			out[i] = expand(a, own)
		}
		return out
	}

	p := &plan{Ref: s.Ref, Dirs: s.Dirs, Devices: s.Devices, OOMScoreAdj: s.OOMScoreAdj, MemoryLimit: s.MemoryLimit,
		Cores: s.Cores, Background: s.Background, Production: s.Production, Share: s.Share, DiscardOutput: s.DiscardOutput, StreamLogsOnly: s.StreamLogsOnly, Exe: exe}
	if testChild {
		p.TestScratch = os.Getenv(testScratchEnv)
	}
	for _, view := range (&plan{Overlay: s.EnvOverlay, SidecarOverlays: s.SidecarOverlays}).overlays() {
		if !filepath.IsAbs(view.Image) || !filepath.IsAbs(view.Root) {
			return nil, fmt.Errorf("runtime: invalid environment overlay paths")
		}
		image, root, scratch := canonical(view.Image), canonical(view.Root), canonical(cmp.Or(s.OverlayRoot, s.Dirs.Scratch))
		if root == scratch || !within(scratch, root) || within(canonical(s.Dirs.Root), image) || within(image, root) {
			return nil, fmt.Errorf("runtime: invalid environment overlay paths")
		}
		o := contract.EnvironmentOverlay{Image: image, Root: root}
		if p.Overlay == nil {
			p.Overlay = &o
		} else {
			p.SidecarOverlays = append(p.SidecarOverlays, o)
		}
	}
	for _, sc := range s.Sidecars {
		env := clone(base)
		for k, v := range sc.Env {
			env[k] = v
		}
		own := ports[sc.Name]
		if own > 0 {
			env[contract.EnvSidecarPrefix+"PORT"] = strconv.Itoa(own)
		}
		m := member{Name: sc.Name, Argv: argv(sc.Command, own), Env: envList(env, own), Dir: workdir}
		if sc.Readiness != nil {
			timeout, err := time.ParseDuration(sc.Readiness.Timeout)
			if err != nil || timeout <= 0 {
				return nil, fmt.Errorf("runtime: sidecar %s readiness timeout %q", sc.Name, sc.Readiness.Timeout)
			}
			path := sc.Readiness.Path
			if !strings.HasPrefix(path, "/") {
				path = "/" + path
			}
			m.Ready, m.ReadyTimeout = urls[sc.Name]+path, timeout
		}
		p.Members = append(p.Members, m)
	}
	p.Members = append(p.Members, member{Argv: argv(s.Command, 0), Env: envList(base, 0), Dir: workdir})

	write := compact([]string{s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Checkpoint, s.Dirs.Scratch})
	managedReadOnly := []string{cfg.PublicImages}
	if cache := canonical(cfg.EnvironmentCache); cache != "" && !within(cache, canonical(s.Dirs.Root)) {
		// Protect a stable parent so a running job also sees future installs
		// as read-only. Pixi can hard-link to files in its download cache.
		// Supervised builds rooted in the cache still populate it.
		if within(cache, canonical(cfg.PublicImages)) {
			managedReadOnly = nil
		}
		managedReadOnly = append(managedReadOnly, cache)
	}
	pol := policy{Sandbox: sandbox, IsolatedBuild: s.IsolatedBuild, PlainPayload: s.PlainPayload, Network: s.Network, Write: canonicalAll(write),
		ReadOnly: canonicalAll(s.ReadOnly), ManagedReadOnly: canonicalAll(managedReadOnly), Ports: policyPorts}
	if s.Eval != nil && sandbox && len(p.Members) == 2 && len(policyPorts) == 1 {
		p.Eval = s.Eval
		pol.StateRoot = canonical(cfg.StateRoot)
	}
	for _, root := range slices.Concat(pol.ReadOnly, pol.ManagedReadOnly) {
		for _, w := range pol.Write {
			if within(root, w) || within(w, root) {
				return nil, fmt.Errorf("runtime: attempt and read-only cache directories overlap")
			}
		}
	}
	read := append(slices.Clone(s.ReadRoots), s.ExecRoots...)
	if s.IsolatedBuild {
		root := canonical(s.Dirs.Root)
		if slices.ContainsFunc(pol.Write, func(path string) bool { return !within(root, path) || path == root }) {
			return nil, fmt.Errorf("runtime: build may only write below its supervisor directory")
		}
		dataRoots := canonicalAll(compact(append(slices.Clone(cfg.Hide), cfg.StateRoot, cfg.BuildDataRoot)))
		if slices.ContainsFunc(read, func(grant string) bool {
			grant = canonical(grant)
			return cfg.StateRoot != "" && within(canonical(cfg.StateRoot), grant) &&
				!within(root, grant)
		}) {
			return nil, fmt.Errorf("runtime: isolated build cannot grant another attempt directory")
		}
		read = append(read, excludeHidden(canonicalAll(buildSystemRoots()), dataRoots)...)
		read = append(read, exe, planPath(s.Dirs.Root))
	} else if sandbox {
		read = append(read, systemRoots(s.Network)...)
		read = append(read, exe, planPath(s.Dirs.Root))
	}
	pol.Read = canonicalAll(compact(read))
	if sandbox && !s.IsolatedBuild && cfg.EnvironmentCache != "" {
		if err := cfg.grantSharedPython(&pol); err != nil {
			return nil, err
		}
	}
	pol.InputPaths = canonicalAll(compact(s.InputPaths))
	// Read grants are not in own: a hidden path inside one stays hidden.
	own := append(compact([]string{cfg.StateRoot, cfg.Enclosing, exe, planPath(s.Dirs.Root)}), pol.Write...)
	if s.IsolatedBuild {
		// Only the current plan and writable build subtree may pierce these
		// roots, even if the worker stores them under a system tool path.
		own = append([]string{exe, planPath(s.Dirs.Root)}, pol.Write...)
	}
	for _, view := range p.overlays() {
		own = append(own, view.Image)
	}
	hidden := slices.Clone(cfg.Hide)
	if s.IsolatedBuild {
		hidden = append(hidden, cfg.StateRoot, cfg.BuildDataRoot)
		own = append(own, s.ReadRoots...)
	}
	pol.Hide = compact(append(hideTargets(canonicalAll(compact(hidden)), canonicalAll(own)), canonicalAll(compact(cfg.Credentials))...))
	if len(s.ImageCopies) > 0 && (cfg.PrivateWheelCache == "" || s.IsolatedBuild) {
		return nil, fmt.Errorf("%w: runtime has no protected wheel cache for the launch", contract.ErrImageCopyUnavailable)
	}
	if cfg.PrivateWheelCache != "" {
		cache := canonical(cfg.PrivateWheelCache)
		copies := filepath.Join(cache, contract.ImageCopiesDir)
		for _, path := range s.ImageCopies {
			path = canonical(path)
			rel, err := filepath.Rel(copies, path)
			if err != nil || !filepath.IsLocal(rel) || filepath.Dir(rel) == "." || filepath.Dir(filepath.Dir(rel)) != "." {
				return nil, fmt.Errorf("%w: invalid environment copy path", contract.ErrImageCopyUnavailable)
			}
			info, err := os.Stat(path)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", contract.ErrImageCopyUnavailable, err)
			}
			if !info.IsDir() {
				return nil, fmt.Errorf("%w: environment copy is not a directory", contract.ErrImageCopyUnavailable)
			}
			pol.ImageCopies = append(pol.ImageCopies, path)
		}
		if !within(cache, canonical(s.Dirs.Root)) && !s.IsolatedBuild {
			if len(pol.ImageCopies) > 0 || slices.ContainsFunc(p.overlays(), func(o contract.EnvironmentOverlay) bool { return within(cache, o.Image) }) {
				pol.PrivateWheelCache = cache
			} else {
				pol.Hide = append(pol.Hide, cache)
			}
		}
	}
	p.Policy = pol
	p.PrivateData = s.PrivateData
	return p, nil
}

// Main and sidecar environments are direct children of the published
// entry roots. Never follow links from staged inputs.
func (cfg Config) grantSharedPython(pol *policy) error {
	cache := canonical(cfg.EnvironmentCache)
	parents := canonicalAll(cfg.EnvironmentEntryParents)
	for _, dir := range pol.Read {
		if !slices.Contains(parents, filepath.Dir(dir)) {
			continue
		}
		python, err := sharedPython(cache, dir)
		if err != nil {
			return fmt.Errorf("runtime: resolve shared interpreter: %w", err)
		}
		if python != "" && !slices.Contains(pol.Read, python) {
			pol.Read = append(pol.Read, python)
		}
	}
	return nil
}

// uv links a venv to a separate interpreter installation. Only that
// installation, including its lib directory, belongs to the environment.
func sharedPython(cacheRoot, dir string) (string, error) {
	bin, err := filepath.EvalSymlinks(filepath.Join(dir, "venv", "bin", "python"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	root := filepath.Join(cacheRoot, "python")
	rel, err := filepath.Rel(root, bin)
	if err != nil || !filepath.IsLocal(rel) || filepath.Dir(rel) == "." {
		return "", nil // system Python or an interpreter bundled inside the environment
	}
	for filepath.Dir(rel) != "." {
		rel = filepath.Dir(rel)
	}
	return filepath.Join(root, rel), nil
}

// deviceEnv binds the attempt's cards. CUDA ordinals and Level Zero indices
// are the job's own view: the host's PCI-ordered selectors, or 0..k-1 when
// only the attempt's device nodes exist inside its sandbox. A job with no
// CUDA card sees none.
func deviceEnv(devices []contract.Device, renumber bool) map[string]string {
	env := map[string]string{}
	var cuda, xpu []string
	for _, d := range devices {
		switch d.Platform {
		case "cuda":
			sel := d.Selector
			if renumber && !d.Guest {
				sel = strconv.Itoa(len(cuda))
			}
			cuda = append(cuda, sel)
		case "xpu":
			sel := d.Selector
			if renumber {
				sel = strconv.Itoa(len(xpu))
			}
			xpu = append(xpu, sel)
		}
	}
	env["CUDA_VISIBLE_DEVICES"] = strings.Join(cuda, ",")
	if len(cuda) > 0 {
		env["CUDA_DEVICE_ORDER"] = "PCI_BUS_ID"
	}
	if len(xpu) > 0 {
		env["ZE_AFFINITY_MASK"] = strings.Join(xpu, ",")
		env["ZE_ENABLE_PCI_ID_DEVICE_ORDER"] = "1"
	}
	return env
}

// hideTargets is what attempts must never read. A hidden path inside
// something the attempt owns (its worker's state root, the launcher binary,
// its plan and folders) is the attempt's own and stays. A hidden folder that
// holds something it owns is replaced by its entries that hold nothing it
// owns (recursively). Every other hidden path is hidden whole, whatever read
// grant covers it: a deny always beats a grant. A hidden path never contains
// an owned one, so every enforcer hides exactly these paths.
func hideTargets(hidden, own []string) []string {
	var out []string
	var visit func(path string)
	visit = func(path string) {
		if slices.ContainsFunc(own, func(o string) bool { return within(o, path) }) {
			return // owned, or inside something owned
		}
		info, err := os.Lstat(path)
		if err != nil {
			return
		}
		if !slices.ContainsFunc(own, func(o string) bool { return within(path, o) }) {
			out = append(out, path)
			return
		}
		if !info.IsDir() {
			return
		}
		entries, _ := os.ReadDir(path)
		for _, e := range entries {
			visit(filepath.Join(path, e.Name()))
		}
	}
	for _, h := range hidden {
		visit(h)
	}
	return compact(out)
}

// excludeHidden rewrites grants so none covers a hidden path: a grant that
// contains one is replaced by its entries, recursively, minus the hidden
// path, and a grant inside a hidden path is dropped. Allow-list enforcers
// (Landlock) use it.
func excludeHidden(grants, hidden []string) []string {
	var out []string
	var visit func(g string)
	visit = func(g string) {
		if slices.ContainsFunc(hidden, func(h string) bool { return within(h, g) }) {
			return
		}
		inner := slices.ContainsFunc(hidden, func(h string) bool { return within(g, h) })
		if !inner {
			out = append(out, g)
			return
		}
		entries, err := os.ReadDir(g)
		if err != nil {
			return
		}
		for _, e := range entries {
			visit(filepath.Join(g, e.Name()))
		}
	}
	for _, g := range grants {
		visit(g)
	}
	return compact(out)
}

func sidecarKey(name string) string {
	return strings.NewReplacer(".", "_", "-", "_").Replace(strings.ToUpper(name))
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// within reports whether path is root or inside it.
func within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && (rel == "." || filepath.IsLocal(rel))
}

// canonical resolves symlinks in the longest existing prefix, so policies
// name the paths the kernel sees (/var is /private/var on macOS).
func canonical(path string) string {
	if path == "" {
		return ""
	}
	path = filepath.Clean(path)
	if r, err := filepath.EvalSymlinks(path); err == nil {
		return r
	}
	parent := filepath.Dir(path)
	if parent == path {
		return path
	}
	return filepath.Join(canonical(parent), filepath.Base(path))
}

func canonicalAll(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		out = append(out, canonical(p))
	}
	return compact(out)
}

func compact(paths []string) []string {
	out := slices.DeleteFunc(slices.Clone(paths), func(p string) bool { return p == "" })
	slices.Sort(out)
	return slices.Compact(out)
}

func clone(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
