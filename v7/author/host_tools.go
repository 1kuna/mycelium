package author

import (
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/interp"
	"mvdan.cc/sh/v3/syntax"
)

// Look at the selected command and its literal callees, not all source in
// the checkout. Unsupported or conditional code leaves placement open.
func (n *named) hostTools(tree string, command []string) (hints []string, requiresXcode bool) {
	scan := toolScan{named: n, tree: tree, seen: map[string]bool{}, tools: map[string]bool{}}
	scan.command(n.dir, command, false)
	return slices.Sorted(maps.Keys(scan.tools)), scan.requiresXcode
}

type toolScan struct {
	*named
	tree          string
	seen          map[string]bool
	tools         map[string]bool
	reads         int
	requiresXcode bool
}

const toolScanFiles = 16
const toolScanBytes = 64 << 10

func (s *toolScan) read(name string) string {
	if s.reads >= toolScanFiles || !inputName(name) || likelySecret.MatchString(name) || credentialFile(name) {
		return ""
	}
	s.reads++
	if local := s.inputs[name]; local != "" {
		f, err := os.Open(local)
		if err != nil {
			return ""
		}
		defer f.Close()
		return toolSource(f)
	}
	if !s.files[name] {
		return ""
	}
	cmd := git(offline(s.ctx), cmp.Or(s.empty, s.root), "cat-file", "blob", s.tree+":"+name)
	out, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		return ""
	}
	text := toolSource(out)
	out.Close()
	cmd.Wait()
	return text
}

func toolSource(r io.Reader) string {
	b, err := io.ReadAll(io.LimitReader(r, toolScanBytes+1))
	if err != nil || len(b) > toolScanBytes {
		return ""
	}
	return string(b)
}

var hostToolName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.+-]{0,79}$`)

func (s *toolScan) require(name string) {
	if len(s.tools) < 24 && hostToolName.MatchString(name) {
		s.tools[name] = true
	}
}

func (s *toolScan) command(dir string, argv []string, nested bool) {
	if len(argv) == 0 || argv[0] == "" || s.reads >= toolScanFiles {
		return
	}
	tool := argv[0]
	args := argv[1:]
	if strings.Contains(tool, "/") {
		if !path.IsAbs(tool) {
			s.script(dir, tool, "")
		}
		return
	}
	if nested && !interp.IsBuiltin(tool) {
		s.require(tool)
	}
	if family, _ := commandRuntime(tool); family == "python" || tool == "python" {
		if len(args) > 0 && strings.HasSuffix(args[0], ".py") {
			s.script(dir, args[0], "python")
		}
		return
	}
	switch tool {
	case "sh", "bash", "dash", "ksh", "zsh":
		if len(args) == 2 && args[0] == "-c" {
			s.shell(dir, args[1], !nested)
		} else if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			s.script(dir, args[0], "shell")
		}
	case "make":
		s.make(dir, args)
	case "npm":
		s.npm(dir, args)
	case "swift":
		if slices.Equal(args, []string{"build"}) && s.appleSwift(dir) {
			s.require("xcrun")
		}
	}
}

func (s *toolScan) script(dir, name, language string) {
	if path.IsAbs(name) {
		return
	}
	name = path.Join(dir, name)
	if s.seen[name] {
		return
	}
	s.seen[name] = true
	text := s.read(name)
	if text == "" {
		return
	}
	switch {
	case language == "python" || path.Base(scriptTool([]byte(text))) == "python3":
		text = pythonStrings.ReplaceAllString(text, "")
		if end := pythonExit.FindStringIndex(text); end != nil {
			text = text[:end[0]]
		}
		if pythonImportsSubprocess.MatchString(text) && !pythonControlFlow.MatchString(text) {
			for _, match := range pythonCommand.FindAllStringSubmatch(text, -1) {
				var argv []string
				for _, arg := range pythonArgument.FindAllStringSubmatch(match[1], -1) {
					argv = append(argv, arg[1])
				}
				s.command(dir, argv, true)
			}
		}
	case language == "shell" || shellScript(name, text):
		s.shell(dir, text, false)
	}
}

var (
	pythonStrings           = regexp.MustCompile(`(?s)""".*?"""|'''.*?'''`)
	pythonImportsSubprocess = regexp.MustCompile(`(?m)^import subprocess[ \t]*(?:#.*)?$`)
	pythonControlFlow       = regexp.MustCompile(`(?m)^(?:if|for|while|try|with|match|raise)\b`)
	pythonExit              = regexp.MustCompile(`(?m)^(?:(?:sys\.exit|os\._exit|exit|quit)[ \t]*\(|raise[ \t]+SystemExit\b)`)
	pythonArgument          = regexp.MustCompile(`["']([A-Za-z0-9_./+-]+)["']`)
	pythonCommand           = regexp.MustCompile(`(?m)^subprocess\.(?:run|check_call|check_output|call|Popen)\(\s*[\[(]\s*((?:["'][A-Za-z0-9_./+-]+["']\s*,\s*)*["'][A-Za-z0-9_./+-]+["'])\s*,?\s*[\])]`)
)

func (s *toolScan) shell(dir, text string, inline bool) {
	f, err := syntax.NewParser().Parse(strings.NewReader(text), "")
	if err != nil {
		return
	}
	errexit := false
	for i, stmt := range f.Stmts {
		if stmt.Background || stmt.Negated {
			inline = false
			continue
		}
		call, ok := stmt.Cmd.(*syntax.CallExpr)
		if !ok {
			// A compound command can change PATH or make a later command
			// conditional. It is outside this straight-line analysis.
			return
		}
		var args []string
		for _, word := range call.Args {
			args = append(args, literalShellWord(word))
		}
		for _, assign := range call.Assigns {
			if assign.Name.Value == "PATH" {
				return
			}
			if assign.Name.Value == "DEVELOPER_DIR" {
				inline = false
			}
		}
		// Require full Xcode only if the inline recipe starts with
		// xcodebuild and its failure would fail the recipe.
		if inline && len(args) > 0 {
			if shellErrexit(args) {
				errexit = true
			} else {
				s.requiresXcode = args[0] == "xcodebuild" && (errexit || i == len(f.Stmts)-1)
				inline = false
			}
		}
		if len(args) == 0 {
			continue
		}
		switch args[0] {
		case "source", ".", "eval", "export", "alias", "exit", "return":
			return
		case "cd":
			if len(args) != 2 || args[1] == "" || path.IsAbs(args[1]) {
				return
			}
			dir = path.Join(dir, args[1])
			if dir != "." && !inputName(dir) {
				return
			}
		case "exec":
			s.command(dir, args[1:], true)
			return
		default:
			s.command(dir, args, true)
		}
	}
}

func shellErrexit(args []string) bool {
	return slices.Equal(args, []string{"set", "-e"}) ||
		slices.Equal(args, []string{"set", "-eu"}) ||
		slices.Equal(args, []string{"set", "-euo", "pipefail"}) ||
		slices.Equal(args, []string{"set", "-e", "-o", "pipefail"})
}

func literalShellWord(word *syntax.Word) string {
	var out strings.Builder
	for _, part := range word.Parts {
		switch p := part.(type) {
		case *syntax.Lit:
			if strings.ContainsAny(p.Value, "\\?*[~") {
				return ""
			}
			out.WriteString(p.Value)
		case *syntax.SglQuoted:
			if p.Dollar {
				return ""
			}
			out.WriteString(p.Value)
		case *syntax.DblQuoted:
			for _, inner := range p.Parts {
				lit, ok := inner.(*syntax.Lit)
				if !ok || strings.Contains(lit.Value, "\\") {
					return ""
				}
				out.WriteString(lit.Value)
			}
		default:
			return ""
		}
	}
	return out.String()
}

func (s *toolScan) npm(dir string, args []string) {
	if len(args) == 0 {
		return
	}
	target := args[0]
	switch target {
	case "run", "run-script":
		if len(args) < 2 {
			return
		}
		target = args[1]
	case "start", "test", "restart", "stop":
	default:
		return
	}
	key := path.Join(dir, "package.json") + ":" + target
	if s.seen[key] {
		return
	}
	s.seen[key] = true
	var pkg struct {
		Scripts              map[string]string
		Dependencies         map[string]string
		DevDependencies      map[string]string
		OptionalDependencies map[string]string
	}
	if json.Unmarshal([]byte(s.read(path.Join(dir, "package.json"))), &pkg) != nil {
		return
	}
	// A dependency can provide a local executable on npm's augmented PATH.
	prior := maps.Clone(s.tools)
	s.shell(dir, pkg.Scripts[target], false)
	for _, dependencies := range []map[string]string{pkg.Dependencies, pkg.DevDependencies, pkg.OptionalDependencies} {
		for name := range dependencies {
			bin := path.Base(name)
			if !prior[bin] {
				delete(s.tools, bin)
			}
		}
	}
}

var (
	makeRule      = regexp.MustCompile(`^([A-Za-z0-9_.-]+):(.*)$`)
	makeOverrides = regexp.MustCompile(`(?m)^[ ]*(?:-?include\s|sinclude\s|(?:ifdef|ifndef|ifeq|ifneq|else|endif)\b|\.DEFAULT_GOAL\s*[:?+]?=|\.ONESHELL\s*:|\.IGNORE\s*:|(?:export\s+)?(?:PATH|SHELL)\s*[:?+]?=)`)
)

func (s *toolScan) make(dir string, args []string) {
	if len(args) > 1 || len(args) == 1 && !hostToolName.MatchString(args[0]) {
		return
	}
	for _, name := range []string{"GNUmakefile", "makefile", "Makefile"} {
		file := path.Join(dir, name)
		if !s.files[file] && s.inputs[file] == "" {
			continue
		}
		text := s.read(file)
		if makeOverrides.MatchString(text) {
			return
		}
		selected := ""
		if len(args) == 1 {
			selected = args[0]
		}
		target := ""
		for line := range strings.SplitSeq(text, "\n") {
			if strings.HasPrefix(line, "\t") {
				if target != "" && target == selected && !strings.ContainsAny(line, "$\\") {
					recipe := strings.TrimSpace(line)
					if !strings.HasPrefix(strings.TrimLeft(recipe, "@+"), "-") {
						s.shell(dir, strings.TrimLeft(recipe, "@+"), false)
					}
				}
				continue
			}
			target = ""
			if m := makeRule.FindStringSubmatch(line); m != nil {
				target = m[1]
				if selected == "" && !strings.HasPrefix(target, ".") {
					selected = target
				}
				// Prerequisites, target-specific variables and inline
				// recipes need Make's evaluator. Skip those rules.
				if rest := strings.TrimSpace(m[2]); rest != "" && !strings.HasPrefix(rest, "#") {
					target = ""
				}
			}
		}
		return
	}
}

var (
	swiftCustomLayout = regexp.MustCompile(`\b(?:path|exclude|sources|plugins):`)
	swiftConditional  = regexp.MustCompile(`(?m)^\s*#(?:if|else|elseif|endif)\b`)
	swiftAppleImport  = regexp.MustCompile(`(?m)^[ \t]*import[ \t]+(?:AppKit|SwiftUI|UIKit)(?:[ \t]*(?://.*)?$)`)
)

// A SwiftPM platforms declaration only sets deployment versions. An
// unconditional Apple framework import in a conventional application target
// is evidence that the build itself needs an Apple SDK.
func (s *toolScan) appleSwift(dir string) bool {
	manifest := s.read(path.Join(dir, "Package.swift"))
	if strings.Count(manifest, ".executableTarget(") != 1 || strings.Count(manifest, ".target(") != 0 ||
		swiftCustomLayout.MatchString(manifest) || swiftConditional.MatchString(manifest) {
		return false
	}
	target := swiftExecutableName.FindStringSubmatch(manifest)
	if target == nil {
		return false
	}
	prefix := path.Join(dir, "Sources", target[1]) + "/"
	var files []string
	for name := range s.files {
		if strings.HasPrefix(name, prefix) && path.Ext(name) == ".swift" {
			if len(files) == toolScanFiles-s.reads {
				return false
			}
			files = append(files, name)
		}
	}
	slices.Sort(files)
	for _, file := range files {
		text := s.read(file)
		if !strings.Contains(text, "/*") && !strings.Contains(text, `"""`) &&
			!swiftConditional.MatchString(text) && swiftAppleImport.MatchString(text) {
			return true
		}
	}
	return false
}

var swiftExecutableName = regexp.MustCompile(`\.executableTarget\(\s*name:\s*"([A-Za-z0-9_-]+)"`)
