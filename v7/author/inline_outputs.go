package author

import (
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// inlineOutputs finds plain output operands without changing how the argument
// mapper handles the rest of the script.
func inlineOutputs(shell, text string) (map[int]bool, [][2]int, error) {
	lang := syntax.LangBash
	switch path.Base(filepath.ToSlash(shell)) {
	case "zsh":
		lang = syntax.LangZsh
	case "ksh":
		lang = syntax.LangMirBSDKorn
	}
	tree, err := syntax.NewParser(syntax.Variant(lang)).Parse(strings.NewReader(text), "")
	if err != nil {
		return nil, nil, err
	}

	outputs := map[int]bool{}
	var bodies [][2]int
	mark := func(word *syntax.Word) {
		start, end := int(word.Pos().Offset()), int(word.End().Offset())
		raw := text[start:end]
		for strings.HasPrefix(raw, "\\\n") {
			raw = raw[2:]
			start += 2
		}
		if len(raw) >= 2 && (raw[0] == '\'' || raw[0] == '"') && raw[len(raw)-1] == raw[0] {
			raw = raw[1 : len(raw)-1]
			start++
		}
		if at := shellWord.FindStringIndex(raw); at != nil && at[0] == 0 && at[1] == len(raw) {
			outputs[start] = true
		}
	}
	syntax.Walk(tree, func(node syntax.Node) bool {
		switch node := node.(type) {
		case *syntax.Redirect:
			if node.Hdoc != nil {
				bodies = append(bodies, [2]int{int(node.Hdoc.Pos().Offset()), int(node.Hdoc.End().Offset())})
				return false
			}
			switch node.Op {
			case syntax.RdrOut, syntax.AppOut, syntax.RdrClob, syntax.AppClob, syntax.DplOut,
				syntax.RdrAll, syntax.AppAll, syntax.RdrAllClob, syntax.AppAllClob, syntax.RdrInOut:
				mark(node.Word)
			}
		case *syntax.CallExpr:
			for _, word := range teeArguments(node.Args) {
				mark(word)
			}
		case *syntax.DblQuoted:
			return false
		}
		return true
	})
	slices.SortFunc(bodies, func(a, b [2]int) int { return a[0] - b[0] })
	return outputs, bodies, nil
}

func teeArguments(args []*syntax.Word) []*syntax.Word {
	for len(args) > 0 {
		program := args[0].Lit()
		args = args[1:]
		switch path.Base(program) {
		case "tee":
			return args
		case "command":
			for len(args) > 0 && (args[0].Lit() == "-p" || args[0].Lit() == "--") {
				args = args[1:]
			}
		case "env":
			for len(args) > 0 && assignment.MatchString(args[0].Lit()) {
				args = args[1:]
			}
		default:
			return nil
		}
	}
	return nil
}
