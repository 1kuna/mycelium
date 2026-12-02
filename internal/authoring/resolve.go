package authoring

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

// ReadJobSpec is the strict author-file decoder shared by submit and spec check.
func ReadJobSpec(path string) (myce.Spec, error) {
	var s myce.Spec
	file, err := os.Open(path)
	if err != nil {
		return s, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 1<<20))
	if err != nil {
		return s, err
	}
	var retired []string
	err = decodeAuthored(data, &s, "expected one YAML job", func(document *yaml.Node) (err error) {
		retired, err = myce.LowerAuthoredInputs(documentRoot(document))
		return err
	})
	if err != nil {
		return s, err
	}
	for name, input := range s.SharedInputs {
		if input.Local != "" {
			return s, fmt.Errorf("inputs.%s: local uploads come from adapter entries (myce run); in a job spec upload it with myce file put and declare its sha256 and size_bytes", name)
		}
	}
	noteRetiredInputs(path, shellQuote(path), retired)
	if err := FoldAdvanced(path, &s); err != nil {
		return s, err
	}
	s.AuthoringOrigin = myce.OriginJobSpec
	return s, nil
}

// decodeAuthored strictly decodes one YAML document after lower rewrites its
// authored-only forms. yaml.v3 decodes the original first, so duplicate keys,
// excessive aliasing and bad merges are refused exactly as before; lower then
// sees a copy with aliases and merge keys expanded the way yaml.v3 applies
// them, and the strict decoder still refuses unknown fields wherever they are.
func decodeAuthored(data []byte, value any, many string, lower func(*yaml.Node) error) error {
	d := yaml.NewDecoder(bytes.NewReader(data))
	var document yaml.Node
	if err := d.Decode(&document); err != nil {
		return err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return errors.New(many)
	}
	var probe any
	if err := document.Decode(&probe); err != nil {
		return err
	}
	expanded, err := myce.ExpandYAML(&document)
	if err != nil {
		return err
	}
	if err := lower(expanded); err != nil {
		return err
	}
	lowered, err := yaml.Marshal(expanded)
	if err != nil {
		return err
	}
	strict := yaml.NewDecoder(bytes.NewReader(lowered))
	strict.KnownFields(true)
	return strict.Decode(value)
}

// documentRoot is the top mapping (or other node) of a parsed document.
func documentRoot(n *yaml.Node) *yaml.Node {
	if n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		return n.Content[0]
	}
	return n
}

type SubmitterFindings struct {
	Linkage  []myce.MachOLinkage
	Notes    []string
	unstaged []string
	Resolved []string
	Findings []myce.ResolveFinding
}

func (s *SubmitterFindings) missing(field, problem, fix string, d error) {
	f := myce.ResolveFinding{Field: field, Side: "submitter", Problem: problem, Fix: fix}
	if d != nil {
		f.Problem = d.Error()
	}
	s.Findings = append(s.Findings, f)
}

// placeholderRef stands in for bytes resolve never uploads or hashes. Only
// size and a stable fake identity reach the queue; submit computes real ones.
func placeholderRef(name string, size int64) myce.FileRef {
	sum := sha256.Sum256([]byte("resolve-placeholder:" + name))
	return myce.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: size}
}

// ResolveInput reads a job spec, or for --resolve an adapter entry,
// and checks submitter-side paths; declared local input hashes are verified.
func ResolveInput(path, filesFrom, entry string, live bool, platform ...string) (myce.ResolveRequest, SubmitterFindings, error) {
	var found SubmitterFindings
	s, err := ReadJobSpec(path)
	if err == nil {
		if len(platform) > 0 {
			return myce.ResolveRequest{}, found, errors.New("--platform requires an adapter entry")
		}
		if filesFrom != "" {
			lowerInputs(&s, filesFrom, "files-from", &found)
		} else if live && len(s.Inputs) > 0 && s.Kind == "" && s.Program == nil {
			found.missing("inputs", "plain-command inputs are uploaded from a local folder, but no --files-from was given", "Pass the same --files-from DIR you will give myce submit.", nil)
			lowerInputs(&s, "", "files-from", &found)
		} else if len(s.Inputs) > 0 {
			found.Resolved = append(found.Resolved, "inputs: NAS-relative; each worker reads them under its own --checkpoint-root (not checked by resolve)")
		}
		return myce.ResolveRequest{Spec: s, UnstagedInputs: found.unstaged}, found, nil
	}
	if !live {
		return myce.ResolveRequest{}, found, err
	}
	specErr := err
	data, readErr := os.ReadFile(path)
	a, adapterErr := DecodeAdapter(data)
	if readErr != nil || adapterErr != nil {
		return myce.ResolveRequest{}, found, specErr
	}
	p, _, err := SelectEntry(a, entry, platform...)
	if err != nil {
		return myce.ResolveRequest{}, found, err
	}
	root, err := os.Getwd()
	if err != nil {
		return myce.ResolveRequest{}, found, err
	}
	InspectSourceLinkage(root, p.Source, &found)
	if p.Native != nil {
		sourceUnverified := !BundleNativeMetadata(p.Native, p.Source, root)
		finding, _ := sourceBundleFinding(root, p.Source)
		if finding != nil {
			found.Findings = append(found.Findings, *finding)
		}
		return myce.ResolveRequest{Spec: p.Spec, Recipe: p.Native, SourceUnverified: sourceUnverified, RequirementReasons: p.RequirementReasons}, found, nil
	}
	lowerInputs(&p.Spec, root, "project-root", &found)
	if err := AttachEnvironmentLock(&p.Spec, root); err != nil {
		found.missing("environment.lock_file", "", "Put the lock and its companion file together under the project root, or use an absolute queue-readable path.", err)
	}
	for name, input := range p.SharedInputs {
		if input.Local == "" {
			continue
		}
		found.unstaged = append(found.unstaged, "shared/"+name)
		local := input.Local
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		info, err := os.Stat(local)
		if err != nil {
			found.missing("inputs."+name+".local", "", "Create the file, or reference an already imported sha256/size or NAS location.", myce.PathReadError("inputs."+name+".local", "submitter", input.Local, "project-root", "", err))
			info = nil
		}
		if info != nil && input.SizeBytes != 0 && input.SizeBytes != info.Size() {
			found.missing("inputs."+name+".size_bytes", "input "+name+": size differs", "Correct size_bytes to match the local file.", nil)
		}
		if info != nil && input.SHA256 != "" {
			ref, hashErr := myce.IdentifyFile(local)
			if hashErr != nil {
				found.missing("inputs."+name+".local", "cannot identify input "+name, "Make the local file readable.", nil)
			} else if input.SHA256 != ref.SHA256 {
				found.missing("inputs."+name+".sha256", "input "+name+": sha256 differs", "Correct sha256 to match the local file.", nil)
			}
		}
		if input.SHA256 == "" {
			size := int64(1)
			if info != nil {
				size = info.Size()
			}
			ref := placeholderRef(name, size)
			input.SHA256, input.SizeBytes = ref.SHA256, ref.SizeBytes
		} else if info != nil && input.SizeBytes == 0 {
			input.SizeBytes = info.Size()
		}
		input.Local = ""
		p.SharedInputs[name] = input
	}
	finding, size := sourceBundleFinding(root, p.Source)
	if finding != nil {
		found.Findings = append(found.Findings, *finding)
	}
	// Entries always ship their source as the frozen archive submit attaches.
	if p.Files == nil {
		p.Files = myce.FileManifest{}
	}
	found.unstaged = append(found.unstaged, "files/.myce-source.tar")
	p.Files[".myce-source.tar"] = placeholderRef(".myce-source.tar", max(1, size))
	p.PrepareSource = true
	return myce.ResolveRequest{Spec: p.Spec, RequirementReasons: p.RequirementReasons, UnstagedInputs: found.unstaged}, found, nil
}

// lowerInputs mirrors submit's inputs-to-files lowering with stat instead of
// hashing or uploading. An empty root lowers names without checking files.
func lowerInputs(s *myce.Spec, root, base string, found *SubmitterFindings) {
	if len(s.Inputs) == 0 {
		return
	}
	files := myce.FileManifest{}
	staged := 0
	for _, name := range slices.Sorted(maps.Keys(s.Inputs)) {
		found.unstaged = append(found.unstaged, "files/"+name)
		source := s.Inputs[name]
		local := source
		if base == "files-from" && !jobfiles.PortablePath(source) {
			found.missing("inputs."+name, "input source must be relative and stay within "+base, "Use a relative input mapping under "+base+".", nil)
			files[name] = placeholderRef(name, 1)
			continue
		}
		if root == "" {
			files[name] = placeholderRef(name, 1)
			continue
		}
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		info, err := os.Stat(local)
		if err == nil && !info.Mode().IsRegular() {
			err = errors.New("input is not a regular file")
		}
		if err != nil {
			fix := "Create the file under " + base + ", or correct the mapping."
			if os.IsNotExist(err) || os.IsPermission(err) {
				err = myce.PathReadError("inputs."+name, "submitter", source, base, "", err)
			}
			found.missing("inputs."+name, "", fix, err)
			files[name] = placeholderRef(name, 1)
			continue
		}
		files[name] = placeholderRef(name, info.Size())
		staged++
	}
	if staged > 0 {
		found.Resolved = append(found.Resolved, fmt.Sprintf("inputs: %d file(s) readable by the submitter; submit uploads them through the file store, so any worker can stage them", staged))
	}
	s.Files, s.Inputs = files, nil
}

// largeSourceMember is where repacking stops being noise: a source archive is
// stored whole, so any edit stores every unchanged large member again (#539).
const largeSourceMember = 16 << 20

// sourceBundleFinding warns when large members dominate a source archive. It
// lists the existing inventory (directory walk or Git tree) without hashing.
func sourceBundleFinding(root string, src jobfiles.Source) (*myce.ResolveFinding, int64) {
	type member struct {
		name string
		size int64
	}
	var members []member
	var total int64
	add := func(name string, size int64) {
		total += size
		if size >= largeSourceMember {
			members = append(members, member{name, size})
		}
	}
	switch {
	case src.Directory != "":
		_ = jobfiles.WalkSourceDirectory(context.Background(), root, src.Directory, func(name, _ string, info os.FileInfo) error {
			add(name, info.Size())
			return nil
		})
	case src.Git != "":
		args := append([]string{"-C", root, "--literal-pathspecs", "ls-tree", "-r", "-l", "-z", "--full-tree", src.Git, "--"}, src.Paths...)
		data, err := exec.Command("git", args...).Output()
		if err != nil {
			return nil, 0
		}
		for _, row := range bytes.Split(data, []byte{0}) {
			header, name, ok := strings.Cut(string(row), "\t")
			fields := strings.Fields(header)
			if !ok || len(fields) != 4 {
				continue
			}
			size, _ := strconv.ParseInt(fields[3], 10, 64)
			add(name, size)
		}
	}
	var large int64
	for _, m := range members {
		large += m.size
	}
	if total == 0 || large*2 < total {
		return nil, total
	}
	slices.SortFunc(members, func(a, b member) int { return int(b.size>>20) - int(a.size>>20) })
	names := []string{}
	for i, m := range members {
		if i == 5 {
			names = append(names, fmt.Sprintf("%d more", len(members)-5))
			break
		}
		names = append(names, fmt.Sprintf("%s (%d MiB)", m.name, m.size>>20))
	}
	return &myce.ResolveFinding{Field: "source", Side: "submitter", Problem: fmt.Sprintf("source is %d MiB and %d%% of it is large members: %s. Each source change repacks them into a new archive, so the store cannot deduplicate them.", total>>20, large*100/total, strings.Join(names, ", ")), Fix: "Move each large unchanging member out of the source into an inputs entry (`NAME: {local: PATH}`, or `myce file put PATH` and then `NAME: {sha256: ..., size_bytes: ...}`) and read it through $MYCE_INPUT_NAME. A Git source can be narrowed with source.paths; a directory source always archives every regular file in it."}, total
}

// ResolveLive merges submitter-side metadata with the queue's current review.
func ResolveLive(ctx context.Context, client myce.Client, request myce.ResolveRequest, findings SubmitterFindings) (myce.ResolveReport, error) {
	var report myce.ResolveReport
	if err := client.Call(ctx, "POST", "/api/resolve", request, &report); err != nil {
		var h *myce.HTTPError
		if errors.As(err, &h) && h.Status == 404 {
			return report, errors.New("this queue predates resolve; upgrade it, or use myce portability")
		}
		return report, err
	}
	report.Linkage = findings.Linkage
	report.Notes = append(report.Notes, findings.Notes...)
	if report.Portability != nil {
		report.Portability.Linkage = findings.Linkage
	}
	report.Resolved = append(findings.Resolved, report.Resolved...)
	report.Findings = append(findings.Findings, report.Findings...)
	if h := myce.ResolveFindingHold(report.Findings); h != nil {
		report.Hold = h
	}
	return report, nil
}
