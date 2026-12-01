package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
	"mycelium/skills"
)

const skillUsage = `usage: myce skill install [--replace] [--dry-run] [DIR...]
       myce skill status [--json] [DIR...]
       myce skill show [FILE]
DIR is a skill folder such as ~/.claude/skills/mycelium. Without DIR, myce uses
the mycelium folder under each agent home that exists: ~/.claude/skills,
~/.agents/skills and $CODEX_HOME/skills (default ~/.codex/skills).`

func skillCommand(args []string, stdout io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		if len(args) == 0 {
			return &exitError{2, errors.New(skillUsage)}
		}
		fmt.Fprintln(stdout, skillUsage)
		return nil
	}
	if args[0] == "show" {
		name := "SKILL.md"
		if len(args) == 2 {
			name = args[1]
		} else if len(args) > 2 {
			return &exitError{2, errors.New(skillUsage)}
		}
		data, err := skills.Mycelium.ReadFile("mycelium/" + strings.TrimPrefix(name, "./"))
		if err != nil {
			return fmt.Errorf("no skill file %q", name)
		}
		_, err = stdout.Write(data)
		return err
	}
	if args[0] != "install" && args[0] != "status" {
		return &exitError{2, fmt.Errorf("unknown skill command %q\n%s", args[0], skillUsage)}
	}
	f := flag.NewFlagSet("skill "+args[0], flag.ContinueOnError)
	f.SetOutput(stdout)
	replace := f.Bool("replace", false, "allow a downgrade or replace a symlink, edited copy or unmanaged copy (edited and unmanaged directories are moved to the user cache)")
	dry := f.Bool("dry-run", false, "print what would change")
	asJSON := f.Bool("json", false, "status as JSON")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	dirs := f.Args()
	for i, d := range dirs {
		abs, err := filepath.Abs(d)
		if err != nil {
			return err
		}
		dirs[i] = abs
	}
	if len(dirs) == 0 {
		dirs = skillbundle.LocalDirs()
	}
	if len(dirs) == 0 {
		return errors.New("no agent home found (~/.claude, ~/.agents, ~/.codex); pass the skill folder, e.g. myce skill install ~/.claude/skills/mycelium")
	}
	s := skillbundle.New(myce.BuildVersion, stdout)
	if args[0] == "install" {
		return s.Install(dirs, *replace, *dry)
	}
	all, err := s.Status(dirs)
	if err != nil {
		return err
	}
	if *asJSON {
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetIndent("", "  ")
		if err := enc.Encode(all); err != nil {
			return err
		}
		_, err := stdout.Write(b.Bytes())
		return err
	}
	for _, r := range all {
		fmt.Fprintf(stdout, "%s: %s (binary %s)\n", r.Dir, r.Description(), r.Binary)
	}
	return nil
}
