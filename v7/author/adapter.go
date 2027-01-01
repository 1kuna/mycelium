package author

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

const (
	maxDocument = 1 << 20
	piecePrefix = contract.PiecePrefix
	// ProductionTargets is the refusal for a production plain entry without
	// explicit targets (output parity).
	productionTargets = "production entries declare explicit targets (output parity); only non-production entries may omit them"
)

var nameRule = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

var errDocumentTooLarge = errors.New("document exceeds 1 MiB")

func readDocument(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxDocument+1))
	if len(data) > maxDocument {
		return nil, errDocumentTooLarge
	}
	return data, err
}

// strict decodes exactly one YAML document of at most 1 MiB with unknown
// fields refused.
func strict(data []byte, v any) error {
	if len(data) > maxDocument {
		return errDocumentTooLarge
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(v); err != nil {
		if err == io.EOF {
			return errOneDocument
		}
		return err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return errOneDocument
	}
	return nil
}

func decodeAdapter(data []byte) (adapterFile, error) {
	var a adapterFile
	if err := strict(data, &a); err != nil {
		return a, err
	}
	var fields struct {
		Entries map[string]authoredFields `yaml:"entries"`
	}
	if err := yaml.Unmarshal(data, &fields); err != nil {
		return a, err
	}
	if a.Schema == 0 {
		a.Schema = 1
	}
	if a.Schema != 1 || a.Project == "" || len(a.Entries) == 0 {
		return a, errors.New("declare project and entries (schema defaults to 1)")
	}
	if a.Default == "" && len(a.Entries) == 1 {
		for name := range a.Entries {
			a.Default = name
		}
	}
	if _, ok := a.Entries[a.Default]; a.Default != "" && !ok {
		return a, errors.New("default must name an entry")
	}
	if err := refuseFlatBesideVariants(data); err != nil {
		return a, err
	}
	statuses := map[string]bool{}
	for name, e := range a.Entries {
		if e.GitHubStatus != "" {
			if statuses[e.GitHubStatus] {
				return a, errors.New("entries must declare different GitHub status names")
			}
			statuses[e.GitHubStatus] = true
		}
		if !nameRule.MatchString(name) {
			return a, fmt.Errorf("invalid entry name %q", name)
		}
		if err := e.FoldAuthoredAdvanced(); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
		a.Entries[name] = e
		if err := e.validate(); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
		if _, err := a.selectEntry(name, ""); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
	}
	return a, nil
}

// GitHubStatusReserved checks only the local reporting declarations.
func GitHubStatusReserved(data []byte, name string) (bool, error) {
	if len(data) > maxDocument {
		return false, errDocumentTooLarge
	}
	var a struct {
		Entries map[string]struct {
			Status string `yaml:"github_status"`
		} `yaml:"entries"`
	}
	if err := yaml.Unmarshal(data, &a); err != nil {
		return false, err
	}
	for _, e := range a.Entries {
		if e.Status == name {
			return true, nil
		}
	}
	return false, nil
}

// refuseFlatBesideVariants reads the raw document: a variant entry is a
// complete recipe, so even an empty flat recipe key beside it is refused.
func refuseFlatBesideVariants(data []byte) error {
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	}
	top := doc.Content[0]
	for i := 0; i+1 < len(top.Content); i += 2 {
		if top.Content[i].Value != "entries" {
			continue
		}
		entries := top.Content[i+1]
		for j := 1; j < len(entries.Content); j += 2 {
			node := entries.Content[j]
			if node.Kind == yaml.AliasNode {
				node = node.Alias
			}
			present := map[string]bool{}
			for k := 0; k < len(node.Content); k += 2 {
				present[node.Content[k].Value] = true
			}
			if !present["variants"] {
				continue
			}
			for _, key := range []string{"run", "execution", "needs", "targets", "environment", "checks"} {
				if present[key] {
					return fmt.Errorf("variants cannot accompany flat %s", key)
				}
			}
		}
	}
	return nil
}

func validIsolation(mode, reason string) error {
	switch {
	case mode != "" && mode != "sandboxed" && mode != "ci" && mode != "unsandboxed":
		return errors.New("isolation must be sandboxed, ci or unsandboxed")
	case mode == "unsandboxed" && strings.TrimSpace(reason) == "":
		return errors.New("isolation: unsandboxed requires a nonempty reason")
	case mode == "" && reason != "":
		return errors.New("reason requires an explicit isolation mode")
	}
	return nil
}

func (e entry) validate() error {
	s := e.Spec
	if err := validIsolation(s.Isolation, s.Reason); err != nil {
		return err
	}
	if e.Version != "" && !nameRule.MatchString(e.Version) {
		return errors.New("version must be a native version label of at most 64 characters")
	}
	if s.Project != "" || s.SubmissionKey != "" || s.Extension != "" || s.ExtensionDigest != "" || s.RequireTarget || len(s.Files) > 0 {
		return errors.New("project belongs to the header; persisted selectors/files/keys are not author fields")
	}
	if e.MemoryClass != "" && e.MemoryClass != "per_item" {
		return errors.New("memory_class must be per_item or omitted")
	}
	if len(e.Variants) > 0 {
		if !zero(s.Run) || s.Execution != nil || !zero(s.Needs) || len(s.Targets) > 0 || !zero(s.Environment) || len(e.Checks.Result) > 0 {
			return errors.New("variants are complete recipes; flat recipe fields cannot accompany variants")
		}
	} else {
		if len(e.Assets) > 0 {
			return errors.New("assets belong to an entry with variants")
		}
		if (len(s.Run.Command) > 0) == (s.Execution != nil) {
			return errors.New("declare exactly one of run or execution")
		}
		command := s.Run.Command
		if s.Execution != nil {
			command = s.Execution.Main.Command
		}
		if len(command) == 0 || command[0] == "" {
			return errors.New("declare application argv before result checks or appended arguments")
		}
		if len(s.Targets) == 0 && production(s) {
			return errors.New(productionTargets)
		}
	}
	if s.Environment.Name != "" && s.Environment.LockFile != "" {
		return errors.New("environment requires name or lock_file, not both")
	}
	if s.After != nil && s.FanOut != nil && s.After.Piece != "" {
		return errors.New("fan_out consumers require the whole parent (omit after.piece)")
	}
	if s.After != nil {
		hasCheck := len(e.Checks.Result) > 0
		for _, v := range e.Variants {
			hasCheck = hasCheck || len(v.Checks.Result) > 0
		}
		if hasCheck {
			return errors.New("unsupported after/check combination (#180)")
		}
	}
	for dest, local := range s.Inputs {
		if !inputName(dest) || local == "" {
			return errors.New("inputs require clean destination names and local paths")
		}
	}
	for dest, prefix := range s.Outputs {
		if !outputDeclaration(dest) || !portable(prefix) {
			return errors.New("outputs require clean relative names and prefixes")
		}
	}
	return nil
}

// selected is one entry lowered: header project applied, defaults filled,
// a native recipe built for a variant entry, and the canonical authoring
// bytes that become submission identity.
type selected struct {
	githubStatus string
	discovery    *Discovery
	sent         *Sent // how a Git HEAD source differs from the commit
	contract.Spec
	Source      source
	Check       []string
	MemoryClass string
	Native      *contract.Extension
	canonical   []byte
}

// PlatformError is an --platform the entry doesn't allow.
type PlatformError struct {
	Platform string
	Allowed  []string
}

func (e *PlatformError) Error() string {
	return fmt.Sprintf("entry_platform_not_allowed: platform %q is not allowed; allowed: [%s]", e.Platform, strings.Join(e.Allowed, ", "))
}

func (a adapterFile) selectEntry(name, narrow string) (selected, error) {
	if name == "" {
		name = a.Default
	}
	if name == "" {
		return selected{}, errors.New("this adapter has several entries and no default; name one with --entry")
	}
	e, ok := a.Entries[name]
	if !ok {
		return selected{}, errors.New("entry does not exist")
	}
	if len(e.Variants) == 0 && zero(e.Needs) {
		e.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}}
	}
	p := selected{Spec: e.Spec, Source: e.Source, Check: e.Checks.Result, MemoryClass: e.MemoryClass, githubStatus: e.GitHubStatus}
	// A pipeline in an adapter contributes to the canonical key below.
	// Only batch files submit pipeline jobs.
	p.Pipeline = nil
	p.Project = a.Project
	if p.Name == "" {
		p.Name = name
	}
	if p.Class == "" && p.Priority == "" {
		p.Class = "experiment"
	}
	if zero(p.Source) {
		p.Source.Git = "HEAD"
	}
	p.Source.trackedOnly = a.TrackedOnly
	if len(e.Variants) > 0 {
		if p.Needs.Translate != "" {
			return p, errors.New("needs.translate belongs on a plain entry or command")
		}
		if err := p.native(name, e); err != nil {
			return p, err
		}
	} else if n := &p.Needs; zero(n.Platform) && !n.RequiresDevice(false) {
		n.Platform = contract.Platform{Required: []string{"cpu"}}
	}
	if err := p.pieces(e.Pieces); err != nil {
		return p, err
	}
	if narrow != "" {
		if err := p.narrow(narrow); err != nil {
			return p, err
		}
	}
	// The canonical selected authoring, apart from its frozen bytes.
	value := &yaml.Node{}
	e.GitHubStatus = "" // client reporting does not change what runs
	if err := value.Encode(e); err != nil {
		return p, err
	}
	orderJob(value)
	orderVariants(value, "")
	var err error
	p.canonical, err = yaml.Marshal(struct {
		Project string     `yaml:"project"`
		Name    string     `yaml:"entry"`
		Value   *yaml.Node `yaml:"value"`
	}{a.Project, name, value})
	if err == nil && narrow != "" {
		p.canonical, err = yaml.Marshal(struct {
			Entry    string `yaml:"entry"`
			Platform string `yaml:"platform"`
		}{string(p.canonical), narrow})
	}
	return p, err
}

// native builds the frozen extension recipe of an entry with variants.
func (p *selected) native(name string, e entry) error {
	x := &contract.Extension{RequirementReasons: e.RequirementReasons, Name: p.Name, Version: e.Version, Purpose: e.Purpose, DefaultClass: p.Class,
		Resumable: p.Resumable, Assets: e.Assets, Notes: e.Notes, Isolation: e.Isolation, Reason: e.Reason}
	x.Outputs = slices.Sorted(maps.Keys(e.Outputs))
	if x.Version == "" {
		x.Version = "1"
	}
	if x.Purpose == "" {
		x.Purpose = "Project entry " + name
	}
	for _, v := range e.Variants {
		if len(v.Execution.Main.Command) == 0 || v.Execution.Main.Command[0] == "" {
			return errors.New("native execution.main requires application argv before result checks")
		}
		if _, ok := v.Baselines["extension:"+x.Name]; !ok {
			return fmt.Errorf("each variant requires its authored extension:%s baseline", x.Name)
		}
		run := v.Execution
		run.Sidecars = nilIfEmpty(run.Sidecars)
		environments := maps.Clone(v.Environments)
		for name, r := range environments {
			r.Platform = v.Target.Platform
			environments[name] = r
		}
		run.Main.Command = checkedCommand(run.Main.Command, v.Checks.Result)
		quality := maps.Clone(v.Quality)
		for name, byPlatform := range quality {
			if byPlatform == nil {
				quality[name] = map[string]contract.QualityMeasurement{}
			}
		}
		x.Variants = append(x.Variants, contract.ExtensionVariant{Quality: quality, Target: v.Target, Needs: v.Needs, Environments: environments,
			Execution: run, Setup: v.Setup, Check: v.Checks.Qualification, Baselines: v.Baselines, References: v.References})
		p.Targets = append(p.Targets, v.Target)
	}
	p.Targets = slices.Compact(p.Targets)
	p.Native = x
	p.Isolation, p.Reason = "", "" // the frozen registration owns native policy
	p.Execution, p.Run, p.Needs, p.Environment, p.Check = nil, contract.RunSpec{}, contract.ResourceNeeds{}, contract.Environment{}, nil
	return nil
}

// pieces lowers plain-entry pieces onto fan_out. Per-piece inputs become
// ordinary inputs under the reserved piece prefix.
func (p *selected) pieces(pieces []piece) error {
	if len(pieces) == 0 {
		return nil
	}
	switch {
	case p.Native != nil:
		return errors.New("pieces are for plain commands; native entries declare fan_out")
	case p.FanOut != nil:
		return errors.New("choose pieces or fan_out")
	case len(pieces) > 256:
		return errors.New("pieces allows at most 256 entries")
	}
	inputs := maps.Clone(p.Inputs)
	if inputs == nil {
		inputs = map[string]string{}
	}
	for dest := range inputs {
		if strings.HasPrefix(dest, piecePrefix) {
			return fmt.Errorf("input names under %s are reserved for pieces", piecePrefix)
		}
	}
	f := &contract.FanOut{}
	seen := map[string]bool{}
	for _, pc := range pieces {
		if !nameRule.MatchString(pc.Key) || seen[pc.Key] {
			return fmt.Errorf("piece key %q must be a unique lowercase name", pc.Key)
		}
		seen[pc.Key] = true
		for dest, local := range pc.Inputs {
			if !inputName(dest) || strings.HasPrefix(dest, piecePrefix) || local == "" {
				return fmt.Errorf("piece %s inputs require clean destination names and local paths", pc.Key)
			}
			inputs[piecePrefix+pc.Key+"/"+dest] = local
		}
		f.Pieces = append(f.Pieces, contract.FanOutPiece{Key: pc.Key, Args: pc.Args})
	}
	p.Inputs, p.FanOut = inputs, f
	return nil
}

// Any and preferred leave the other accelerators available. CPU requires
// an explicit choice or fallback.
func allows(p contract.Platform, want string, cpuFallback bool) bool {
	if want == "cpu" {
		return cpuFallback || slices.Contains(p.Required, want) || slices.Contains(p.Preferred, want)
	}
	return len(p.Required) == 0 || slices.Contains(p.Required, want)
}

// narrow keeps one allowed platform (myce run --platform), so variant and
// plain entries share one boundary. Explicit targets stay constraints.
func (p *selected) narrow(want string) error {
	allowed := func(c string) bool {
		if p.Native != nil {
			return slices.ContainsFunc(p.Native.Variants, func(v contract.ExtensionVariant) bool { return v.Target.Platform == c })
		}
		if c == "cpu" && p.Needs.RequiresDevice(p.AllowCPUFallback) {
			return false
		}
		if !allows(p.Needs.Platform, c, p.AllowCPUFallback) {
			return false
		}
		return len(p.Targets) == 0 || slices.ContainsFunc(p.Targets, func(t contract.ExecutionTarget) bool { return t.Platform == "" || t.Platform == c })
	}
	var names []string
	for _, c := range []string{"cpu", "cuda", "fake", "metal", "xpu"} {
		if allowed(c) {
			names = append(names, c)
		}
	}
	if !slices.Contains(names, want) {
		return &PlatformError{want, names}
	}
	p.OnlyPlatform = true
	p.Targets = slices.DeleteFunc(slices.Clone(p.Targets), func(t contract.ExecutionTarget) bool { return t.Platform != "" && t.Platform != want })
	if p.Native != nil {
		x := *p.Native
		x.Variants = slices.DeleteFunc(slices.Clone(x.Variants), func(v contract.ExtensionVariant) bool { return v.Target.Platform != want })
		p.Native = &x
	} else {
		p.Needs.Platform = contract.Platform{Required: []string{want}}
		if want == "cpu" && p.AllowCPUFallback {
			if field, _ := p.Needs.GPU.Invalid(); field == "" {
				p.Needs.GPU = nil
			}
		}
		p.AllowCPUFallback = false // a GPU-narrowed run stays on that GPU
	}
	return nil
}

// checkedCommand runs the result check after the command: the check argv
// sits in fixed positional parameters and the command and later arguments
// stay separate shell parameters.
func checkedCommand(command, check []string) []string {
	if len(check) == 0 || len(command) == 0 || command[0] == "" {
		return slices.Clone(command)
	}
	var script strings.Builder
	for i := range check {
		fmt.Fprintf(&script, "myce_check_%d=$1; shift\n", i)
	}
	// The wrapper outlives the command's stop handler; the worker signals
	// the payload itself, so forwarding TERM here would send it twice.
	script.WriteString("trap ':' TERM\n\"$@\"\n")
	for i := range check {
		if i > 0 {
			script.WriteByte(' ')
		}
		fmt.Fprintf(&script, "\"$myce_check_%d\"", i)
	}
	return append(append([]string{"sh", "-ec", script.String(), "myce-result"}, check...), command...)
}

// portable is a clean relative path that means the same on every OS.
func portable(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.HasPrefix(name, "../") &&
		!filepath.IsAbs(name) && filepath.Clean(name) == name && !strings.ContainsAny(name, "\\\x00\r\n:")
}

// inputName is a portable destination outside the reserved staging names.
func inputName(name string) bool {
	return portable(name) && !contract.SourcePart(name) && name != ".myce-inputs" && !strings.HasPrefix(name, ".myce-inputs/")
}

// outputDeclaration is a file, a folder ("dir/") or a glob.
func outputDeclaration(d string) bool {
	base, folder := strings.CutSuffix(d, "/")
	if !portable(base) {
		return false
	}
	if !folder && strings.ContainsAny(base, "*?[") {
		_, err := path.Match(base, "")
		return err == nil
	}
	return true
}
