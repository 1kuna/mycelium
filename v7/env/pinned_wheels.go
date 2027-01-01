package env

import (
	"archive/zip"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/pelletier/go-toml/v2"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

var authoredHash = regexp.MustCompile(`--hash=sha256:([a-fA-F0-9]{64})`)

// pinnedInstall is one installation of pinned wheels into a clean venv.
type pinnedInstall struct {
	recipe        contract.EnvironmentRecipe
	dir           string // holds the lock file, the installer's working directory
	scratch       string // worker-owned, on the wheel cache's volume
	python        string
	env           map[string]string
	cache         string // uv cache for the served wheels; empty keeps env's
	unsized       uint64 // bytes to reserve for a wheel of unknown length
	logs          io.Writer
	run           func(env map[string]string, args ...string) error
	budget        *wheelBudget // reserves an archive, and what it unpacks to before uv gets it
	partial       bool         // leaves out packages with no wheel, which the caller installs
	built         *sourceWheels
	reserveSource func(path string, bytes uint64) (func(), error)
}

var (
	requirementName   = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._-]*)(\[[^\]]*\])?\s*(==|@)\s*(\S+)\s*(;.*)?$`)
	requirementHashes = regexp.MustCompile(`(?:[ \t]+--hash(?:=|[ \t]+)[a-zA-Z0-9]+:[a-fA-F0-9]+)+$`)
)

func withoutHashes(line string) string {
	return requirementHashes.ReplaceAllString(line, "")
}

// syncPinnedWheels installs registry pins from archives the worker keeps.
// uv downloads and unpacks all its wheels at once and discards every
// unfinished one when it stops, so a large install that keeps being
// interrupted can transfer its full size each time and retain nothing.
// Here uv still resolves, selects and installs. The worker's wheel broker
// downloads, and each archive survives the installer by digest.
//
// It reports false with no error when uv should install directly: for a
// source build, another registry, no room to keep the archives or a wheel
// the registry refused. The venv is still clean then. With a budget, a machine
// with no room for the environment itself is errNoUnpackRoom instead.
func (c *Cache) syncPinnedWheels(ctx context.Context, req contract.EnvRequest, in pinnedInstall) (bool, error) {
	r := in.recipe
	raw := string(r.Files["requirements.txt"])
	locked := (in.budget != nil || in.partial) && len(r.Files["uv.lock"]) != 0
	if !c.keepsWheels(req) || !locked && (len(r.Files) != 1 || !registryRequirements(raw, false) && (in.budget == nil || !linkedRequirements(raw))) {
		return false, nil
	}
	direct := func(reason string) (bool, error) {
		fmt.Fprintf(in.logs, "environment %s: uv is installing directly: %s\n", short(r.Key), reason)
		return false, nil
	}
	planFile := filepath.Join(in.dir, wheelPlanFile)
	defer os.Remove(planFile)
	links, rest, toPlan, err := planLinks(in.dir, raw)
	if err != nil {
		return false, err
	}
	compile := []string{"pip", "compile", "--no-build", "--no-deps", "--python", in.python,
		"--format", wheelPlanFile, "-o", wheelPlanFile, toPlan}
	if locked {
		compile = []string{"export", "--offline", "--frozen", "--no-dev", "--no-emit-project", "--format", wheelPlanFile, "-o", wheelPlanFile}
	} else if r.PublicPackages {
		compile = append(compile, "--no-config")
	}
	if in.built != nil {
		if err := os.WriteFile(planFile, in.built.plan, 0600); err != nil {
			return false, err
		}
	} else if err := in.run(in.env, compile...); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return false, err
		}
		return direct("the pins have no wheel-only plan")
	}
	if in.budget != nil {
		in.budget.planned()
	}
	plan, err := readPinnedPlan(in.dir, rest, in.partial || in.built != nil)
	if err != nil {
		return direct("the worker cannot verify every planned wheel")
	}
	plan.add(links)
	if in.built != nil {
		plan.add(in.built.wheels)
	}
	for _, link := range links {
		// A line can also name its package only by its address.
		if plan.names(link.name) > 1 {
			return direct("two lines install " + link.name)
		}
	}
	if len(plan.packages) == 0 {
		return direct("no package has a wheel")
	}
	wheels := cmp.Or(c.public, c.sharedWheels, c)
	wheels.mu.Lock()
	wheels.inUse[r.Key]++ // keeps the record of which wheels this recipe used
	wheels.mu.Unlock()
	defer wheels.Release(r.Key)
	fetch := ctx
	if in.budget == nil || req.Spare() {
		// Retaining an archive is work ahead of need. It must not evict
		// what waiting jobs read.
		fetch = files.WithBackground(ctx)
	}
	room := wheels.wheelRoom(in.unsized)
	var admit func(*os.File, int64) error
	if in.budget != nil {
		room, admit = in.budget.room, in.budget.admit
	}
	lock, server, err := wheels.serveWheels(fetch, in.scratch, r.Key, "", room, plan, admit, !req.PrivateOutput)
	if err != nil {
		return false, err
	}
	defer server.release()
	if err := os.WriteFile(planFile, lock, 0600); err != nil {
		return false, err
	}
	env := maps.Clone(in.env)
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		env[key] = strings.Trim(env[key]+",127.0.0.1", ",")
	}
	// The broker replies once a whole archive is verified, and it watches
	// the registry's progress itself.
	env["UV_HTTP_TIMEOUT"] = "86400"
	if in.cache != "" {
		env["UV_CACHE_DIR"] = in.cache
	}
	sync := []string{"pip", "sync", "--python", in.python, "--no-config", "--no-build", "--no-index", "--require-hashes", wheelPlanFile}
	if locked {
		// A lock can name packages with no wheel for this machine.
		if err := in.run(env, append(sync, "--dry-run")...); err != nil {
			if ctx.Err() != nil || !IsInstallerExit(err) {
				return false, err
			}
			return direct("a locked package has no wheel for this machine")
		}
	}
	fmt.Fprintf(in.logs, "environment %s: installing verified wheels\n", short(r.Key))
	err = in.run(env, sync...)
	if err == nil {
		return true, nil
	}
	failure := server.close()
	if errors.Is(failure, errNoUnpackRoom) {
		return false, failure
	}
	if failure == nil || ctx.Err() != nil || !IsInstallerExit(err) {
		return false, err
	}
	reason, _, _ := strings.Cut(failure.Error(), "\n") // each wheel has its own
	return direct("the worker could not keep a wheel this install needs: " + reason)
}

// sourceWheels are the packages of a requirements file that have no wheel,
// built into wheels, and uv's plan for the file.
type sourceWheels struct {
	plan     []byte
	wheels   []namedWheel
	markers  map[string]string // platform selections from a frozen export
	compiled bool              // one holds native code
}

type namedWheel struct {
	name, version, marker string
	wheel                 directWheel
}

// planLinks takes the wheels out of requirements that need no plan: a link with
// its author's hash says everything the plan would. uv would download each of
// them, often most of the environment, only to plan it. A package that another
// line names too is left for uv, which refuses lines that disagree. The other
// lines are in toPlan, a file in dir.
func planLinks(dir, requirements string) (links []namedWheel, rest, toPlan string, err error) {
	named := map[string]int{}
	for line := range requirementLines(requirements) {
		named[normalizedPackage(leadingPackage.FindString(line))]++
	}
	var lines []string
	for line := range requirementLines(requirements) {
		source, digests, linked := linkedWheel(line)
		name := normalizedPackage(leadingPackage.FindString(line))
		if linked && len(digests) == 1 && named[name] == 1 && !strings.Contains(line, ";") {
			wheel, err := publicWheel(source, digests[0])
			if parts := strings.Split(wheel.filename, "-"); err == nil && len(parts) >= 5 && normalizedPackage(parts[0]) == name {
				links = append(links, namedWheel{name: name, version: parts[1], wheel: wheel})
				continue
			}
		}
		lines = append(lines, line)
	}
	if len(links) == 0 {
		return nil, requirements, "requirements.txt", nil
	}
	rest, toPlan = strings.Join(lines, "\n")+"\n", "to-plan.txt"
	return links, rest, toPlan, os.WriteFile(filepath.Join(dir, toPlan), []byte(rest), 0600)
}

var leadingPackage = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*`)

// buildSourceWheels runs the build code of those packages alone, inside the
// build volume, and copies out the wheels uv made of them. It returns nil when
// uv should install the whole file on the volume.
func buildSourceWheels(ctx context.Context, in pinnedInstall) (*sourceWheels, error) {
	if err := in.run(in.env, "venv", "--no-project", "--python", in.recipe.Python, in.env["UV_PROJECT_ENVIRONMENT"]); err != nil {
		return nil, err
	}
	_, _, toPlan, err := planLinks(in.dir, string(in.recipe.Files["requirements.txt"]))
	if err != nil {
		return nil, err
	}
	if err := in.run(in.env, "pip", "compile", "--no-deps", "--python", in.python,
		"--format", wheelPlanFile, "-o", wheelPlanFile, toPlan); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return nil, err
		}
		return nil, nil
	}
	out := &sourceWheels{}
	if out.plan, err = confine.ReadFile(in.dir, wheelPlanFile, contract.RequestBodyLimit); err != nil {
		return nil, nil
	}
	var planned struct {
		Packages []map[string]any `toml:"packages"`
	}
	if toml.Unmarshal(out.plan, &planned) != nil {
		return nil, nil
	}
	versions := map[string]string{} // of the packages with no wheel
	for _, pkg := range planned.Packages {
		if name, _ := pkg["name"].(string); !hasWheel(pkg) {
			versions[normalizedPackage(name)], _ = pkg["version"].(string)
		}
	}
	if len(versions) == 0 {
		return nil, nil // something else kept the wheels from installing
	}
	var lines []string
	for line := range requirementLines(string(in.recipe.Files["requirements.txt"])) {
		if m := requirementName.FindStringSubmatch(withoutHashes(line)); m != nil {
			if _, build := versions[normalizedPackage(m[1])]; !build {
				continue
			}
		} else if line[0] != '-' {
			continue
		}
		lines = append(lines, line)
	}
	const sources = "sources.txt"
	if err := os.WriteFile(filepath.Join(in.dir, sources), []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		return nil, err
	}
	fmt.Fprintf(in.logs, "environment %s: building %d packages that have no wheel\n", short(in.recipe.Key), len(versions))
	if err := in.run(in.env, "pip", "install", "--no-deps", "--python", in.python, "-r", sources); err != nil {
		return nil, err
	}
	return collectSourceWheels(ctx, in, out, versions)
}

// buildLockedSourceWheels uses uv's frozen resolution for source packages
// while keeping registry wheels out of the bounded build volume.
func buildLockedSourceWheels(ctx context.Context, in pinnedInstall) (*sourceWheels, error) {
	if err := in.run(in.env, "export", "--offline", "--frozen", "--no-dev", "--no-emit-project",
		"--format", wheelPlanFile, "-o", wheelPlanFile); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return nil, err
		}
		return nil, nil
	}
	data, err := confine.ReadFile(in.dir, wheelPlanFile, contract.RequestBodyLimit)
	if err != nil {
		return nil, err
	}
	var plan struct {
		Packages []map[string]any `toml:"packages"`
	}
	if toml.Unmarshal(data, &plan) != nil {
		return nil, nil
	}
	versions := make(map[string]string)
	out := &sourceWheels{plan: data, markers: make(map[string]string)}
	seen := make(map[string]bool)
	args := []string{"sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", in.recipe.Python}
	for _, pkg := range plan.Packages {
		name, _ := pkg["name"].(string)
		version, _ := pkg["version"].(string)
		name = normalizedPackage(name)
		// An export may contain multiple versions behind platform markers.
		// A name-wide exclusion would skip the source variant too.
		if seen[name] || name == "" || version == "" {
			return nil, nil
		}
		seen[name] = true
		if hasWheel(pkg) {
			args = append(args, "--no-install-package", name)
		} else {
			versions[name] = version
			if marker, marked := pkg["marker"]; marked {
				value, ok := marker.(string)
				if !ok || value == "" {
					return nil, nil
				}
				out.markers[name] = value
			}
		}
	}
	if len(versions) == 0 || len(versions) == len(seen) {
		return nil, nil
	}
	fmt.Fprintf(in.logs, "environment %s: building %d packages that have no wheel\n", short(in.recipe.Key), len(versions))
	if err := in.run(in.env, args...); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return nil, err
		}
		return nil, nil
	}
	return collectSourceWheels(ctx, in, out, versions)
}

func collectSourceWheels(ctx context.Context, in pinnedInstall, out *sourceWheels, versions map[string]string) (result *sourceWheels, err error) {
	cache := in.env["UV_CACHE_DIR"]
	found, err := wheelsBuiltHere(ctx, cache)
	if err != nil {
		return nil, err
	}
	matched := make(map[string]string, len(versions))
	for _, rel := range found {
		name, rest, _ := strings.Cut(filepath.Base(rel), "-")
		builtVersion, _, _ := strings.Cut(rest, "-")
		name = normalizedPackage(name)
		version, ok := versions[name]
		if !ok || builtVersion != version {
			continue // built to build another
		}
		if matched[name] != "" {
			return nil, nil // a build dependency produced another wheel for this pin
		}
		matched[name] = rel
	}
	if len(matched) != len(versions) {
		return nil, nil
	}
	out.compiled = compiledHere(found)
	dir := filepath.Join(in.scratch, "source-wheels")
	if err := os.Mkdir(dir, 0700); err != nil {
		return nil, err
	}
	defer func() {
		if result == nil {
			err = errors.Join(err, os.RemoveAll(dir))
		}
	}()
	for _, name := range slices.Sorted(maps.Keys(matched)) {
		rel := matched[name]
		dest := filepath.Join(dir, filepath.Base(rel))
		digest, err := copyBuiltWheel(ctx, cache, rel, dest, in.reserveSource)
		if errors.Is(err, files.ErrNoRoom) || errors.Is(err, syscall.ENOSPC) {
			fmt.Fprintf(in.logs, "environment %s: keeping source wheels on the build volume because the worker has no room to copy them\n", short(in.recipe.Key))
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		out.wheels = append(out.wheels, namedWheel{name: name, version: versions[name], marker: out.markers[name],
			wheel: directWheel{filename: filepath.Base(rel), digest: digest, local: dest}})
	}
	return out, nil
}

// wheelsBuiltHere lists the wheels uv built from source, by their paths in its
// cache. It keeps each beside its source.
func wheelsBuiltHere(ctx context.Context, cache string) (found []string, err error) {
	err = filepath.WalkDir(cache, func(path string, entry fs.DirEntry, err error) error {
		if path == cache && errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil || ctx.Err() != nil {
			return errors.Join(err, ctx.Err())
		}
		rel, err := filepath.Rel(cache, path)
		if err != nil {
			return err
		}
		top, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
		if entry.IsDir() && (entry.Name() == "src" || rel != "." && !strings.HasPrefix(top, "sdists-")) {
			return fs.SkipDir
		}
		if entry.Type().IsRegular() && wheelFilename.MatchString(entry.Name()) {
			found = append(found, rel)
		}
		return nil
	})
	return found, err
}

// compiledHere reports whether any of these wheels holds native code. A build
// can choose it for this machine's processor and C library.
func compiledHere(wheels []string) bool {
	return slices.ContainsFunc(wheels, func(name string) bool { return !strings.HasSuffix(name, "-none-any.whl") })
}

func copyBuiltWheel(ctx context.Context, cache, rel, dest string, reserve func(string, uint64) (func(), error)) (digest string, err error) {
	from, err := confine.Open(cache, rel)
	if err != nil {
		return "", err
	}
	defer from.Close()
	info, err := from.Stat()
	if err != nil {
		return "", err
	}
	size := info.Size()
	if reserve != nil {
		release, err := reserve(dest, allocationBytes(uint64(size)))
		if err != nil {
			return "", err
		}
		defer release()
	}
	to, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, to.Close()) }()
	h := sha256.New()
	// Streaming a sparse wheel allocates its logical size on the worker's
	// disk. A changing input cannot grow the copy past the reserved bytes.
	_, err = io.CopyN(io.MultiWriter(to, h), contextReader{ctx, from}, size)
	return hex.EncodeToString(h.Sum(nil)), err
}

// keepsWheels is false for an attempt-owned cache, which is deleted with its
// attempt.
func (c *Cache) keepsWheels(req contract.EnvRequest) bool {
	return !req.AttemptOnly && c.measurements == nil
}

var errNoUnpackRoom = errors.New("no room to unpack the environment")

// wheelHardlinks tests the mounts uv will use. Matching filesystem device
// numbers alone do not allow links across separate mounts.
func wheelHardlinks(env map[string]string) bool {
	if env["UV_LINK_MODE"] != "hardlink" {
		return false
	}
	cache := env["UV_CACHE_DIR"]
	if err := os.MkdirAll(cache, 0700); err != nil {
		return false
	}
	probe, err := os.CreateTemp(cache, ".myce-link-")
	if err != nil {
		return false
	}
	defer os.Remove(probe.Name())
	if err := probe.Close(); err != nil {
		return false
	}
	link := filepath.Join(env["UV_PROJECT_ENVIRONMENT"], filepath.Base(probe.Name()))
	return os.Link(probe.Name(), link) == nil && os.Remove(link) == nil
}

// wheelBudget is the disk reservation of an install on the worker's own disk.
// Each kept archive takes its part of the reservation along into the cache.
// The rest covers what uv writes, and grows when an archive needs more.
type wheelBudget struct {
	hardlinks bool // uv can link the unpack cache into the venv
	mu        sync.Mutex
	hold      contract.DiskReservation
	path      string // of the hold's write that grows
	write     context.Context
	grew      func(held uint64)
	unsized   uint64 // for an archive of unknown length
	held      uint64 // for uv, written or not
	total     uint64 // the most uv writes for the archives admitted so far
	charged   uint64 // of held, on disk already
	written   func() uint64
	least     uint64 // the payload of those archives
	kept      uint64 // archives, which a build without them could evict
}

func (b *wheelBudget) cover(ctx context.Context, bytes uint64) error {
	if b.hold == nil || bytes <= b.held {
		return nil
	}
	if err := files.Grow(ctx, b.hold, map[string]uint64{b.path: bytes - b.held}); err != nil {
		return err
	}
	b.held = bytes
	return nil
}

// planned adds what uv wrote to plan the install: it downloads each direct link
// to learn its digest. That is no part of any archive, so without this it would
// use up the room of the archives.
func (b *wheelBudget) planned() {
	if b.hold == nil {
		return
	}
	written := b.written()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.total = contract.AddBytes(b.total, max(written, b.charged))
}

func (b *wheelBudget) room(ctx context.Context, size int64) (contract.DiskReservation, error) {
	bytes := b.unsized
	if size > 0 {
		bytes = uint64(size)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.cover(ctx, contract.AddBytes(b.total, bytes)); err != nil {
		return nil, err
	}
	part, err := files.Carve(ctx, b.hold, bytes)
	if err == nil && part != nil {
		b.held -= bytes
	}
	return part, err
}

// admit covers the most disk uv can take to install a wheel: the archive,
// which uv saves first if it can't unpack the stream, and the unpacked
// files in both the cache and venv if uv has to copy.
func (b *wheelBudget) admit(archive *os.File, size int64) error {
	wheel, err := zip.NewReader(archive, size)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.kept = contract.AddBytes(b.kept, uint64(size))
	b.total = contract.AddBytes(b.total, uint64(size))
	for _, file := range wheel.File {
		bytes := allocationBytes(file.UncompressedSize64)
		b.total = contract.AddBytes(b.total, bytes)
		if !b.hardlinks {
			b.total = contract.AddBytes(b.total, bytes)
		}
		b.least = contract.AddBytes(b.least, file.UncompressedSize64)
	}
	before := b.held
	err = b.cover(b.write, b.total)
	if b.held > before {
		b.grew(b.held)
	}
	if !errors.Is(err, files.ErrNoRoom) {
		return err
	}
	// A build volume needs no archives, but it needs the environment twice. If
	// it might still fit, uv installs there instead.
	most := contract.AddBytes(b.held, contract.AddBytes(b.kept, files.ReservationRoom(err, 0)))
	if contract.AddBytes(b.least, b.least) > most {
		return fmt.Errorf("%w: %w", errNoUnpackRoom, err)
	}
	return err
}

// charge keeps moving what uv has written from the reservation's pending bytes
// to the disk's used ones, until the returned function stops it. Otherwise
// every byte would count twice against other work. dir holds all uv writes. It
// links or clones the files in venv from its cache, so those take no room.
func (b *wheelBudget) charge(dir, venv string) (stop func()) {
	if b.hold == nil {
		return func() {}
	}
	b.written = func() (written uint64) {
		_ = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && path == venv {
				return fs.SkipDir
			}
			if err == nil && entry.Type().IsRegular() {
				if n, err := allocatedBytes(path); err == nil {
					written += n
				}
			}
			return nil // uv moves files while this looks
		})
		return written
	}
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		var before uint64
		for last := false; ; {
			began := time.Now()
			written := b.written()
			// A folder uv renames during the walk can be seen under both names,
			// so while uv runs only what two walks agree on counts.
			sure := written
			if !last {
				sure = min(written, before)
			}
			before = written
			b.mu.Lock()
			if sure > b.charged {
				files.Charge(b.hold, sure-b.charged)
				b.charged = sure
			}
			b.mu.Unlock()
			if last {
				return
			}
			select {
			case <-quit:
				last = true
			case <-time.After(max(time.Second, 20*time.Since(began))):
			}
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}

// readPinnedPlan parses uv's plan and drops every candidate the author's
// hashes exclude. uv compile reports hashes without enforcing them.
func readPinnedPlan(dir, requirements string, partial bool) (wheelPlan, error) {
	data, err := confine.ReadFile(dir, wheelPlanFile, contract.RequestBodyLimit)
	if err != nil {
		return wheelPlan{}, err
	}
	plan, err := parseWheelPlan(data, false, partial)
	if err != nil {
		return wheelPlan{}, err
	}
	pins := make(map[string][]string)
	for line := range requirementLines(requirements) {
		if source, digests, _ := linkedWheel(line); len(digests) != 0 {
			// uv reports the digest of what the server sent, not the author's.
			at := slices.IndexFunc(plan.wheels, func(w plannedWheel) bool { return w.wheel.source == source })
			if at < 0 && !strings.Contains(line, ";") || at >= 0 && slices.ContainsFunc(digests, func(d string) bool { return d != plan.wheels[at].wheel.digest }) {
				return wheelPlan{}, fmt.Errorf("%w: no wheel matches the hash of its link", contract.ErrPublicEnvironment)
			}
		}
		if match := pinnedRequirement.FindStringSubmatch(line); match != nil {
			name := normalizedPackage(match[1])
			for _, hash := range authoredHash.FindAllStringSubmatch(line, -1) {
				pins[name] = append(pins[name], strings.ToLower(hash[1]))
			}
		}
	}
	for _, pkg := range plan.packages {
		name := pkg["name"].(string) // checked by parseWheelPlan
		allowed := pins[normalizedPackage(name)]
		if len(allowed) == 0 {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(wheelCandidates(pkg)), func(candidate any) bool {
			wheel, err := reportedWheel(candidate)
			return err != nil || !slices.Contains(allowed, wheel.digest)
		})
		if len(kept) == 0 {
			return wheelPlan{}, fmt.Errorf("%w: no wheel of %s matches its pinned hash", contract.ErrPublicEnvironment, name)
		}
		if pkg["archive"] == nil {
			pkg["wheels"] = kept
		}
	}
	return plan, nil
}
