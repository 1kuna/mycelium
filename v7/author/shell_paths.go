package author

import (
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/expand"
	"mvdan.cc/sh/v3/syntax"
)

const inlinePathNote = `Unmapped paths in inline text run as written. To send a local path explicitly, pass it as a separate argument (for example, sh -c 'cat "$1"' sh PATH).`

// shellPaths changes only literal paths in executable shell syntax. Splice the
// replacements into the source so comments, quoting of unrelated words, and
// here documents stay as written.
func (n *named) shellPaths(shell, text string) (string, error) {
	lang := syntax.LangBash
	switch path.Base(filepath.ToSlash(shell)) {
	case "sh", "dash", "ash":
		lang = syntax.LangPOSIX
	case "zsh":
		lang = syntax.LangZsh
	case "fish":
		return text, n.inlinePaths(text)
	}
	tree, err := syntax.NewParser(syntax.Variant(lang)).Parse(strings.NewReader(text), "")
	if err != nil {
		return text, n.inlinePaths(text)
	}
	type edit struct {
		start, end int
		text       string
	}
	var edits []edit
	mapWord := func(word *syntax.Word, program, output bool) {
		if err != nil || word == nil {
			return
		}
		value := literalShellPath(word)
		flag, name := argumentValue(value)
		if name == "" {
			return
		}
		whole := word.Pos().Offset() == 0 && int(word.End().Offset()) == len(text) && filepath.IsLocal(name)
		if n.empty == "" && (filepath.IsAbs(name) || strings.HasPrefix(filepath.ToSlash(name), "../")) {
			abs := n.abs(name)
			_, inside := n.inside(abs)
			info, statErr := os.Stat(abs)
			whole = output || inside || statErr == nil && info.Mode().IsRegular() || n.givenPath(abs) != ""
			if !whole {
				n.note(inlinePathNote)
			}
		}
		mapped, mapErr := n.path(name, whole, output)
		err = mapErr
		if err != nil || mapped == name {
			return
		}
		if program {
			file := path.Join(n.dir, mapped)
			if !strings.Contains(mapped, "/") && (n.files[file] || n.inputs[file] != "") {
				mapped = "./" + mapped
			}
		}
		quoted, quoteErr := syntax.Quote(flag+mapped, lang)
		err = quoteErr
		if err == nil {
			n.noteMapping(name, mapped)
			edits = append(edits, edit{int(word.Pos().Offset()), int(word.End().Offset()), quoted})
		}
	}
	syntax.Walk(tree, func(node syntax.Node) bool {
		switch node := node.(type) {
		case *syntax.CallExpr:
			for i, word := range node.Args {
				mapWord(word, i == 0, false)
			}
		case *syntax.Assign:
			mapWord(node.Value, false, false)
		case *syntax.Redirect:
			switch node.Op {
			case syntax.RdrOut, syntax.AppOut, syntax.RdrClob, syntax.AppClob,
				syntax.RdrAll, syntax.AppAll, syntax.RdrAllClob, syntax.AppAllClob, syntax.RdrInOut:
				mapWord(node.Word, false, true)
			case syntax.RdrIn:
				mapWord(node.Word, false, false)
			}
			return false
		}
		return err == nil
	})
	if err != nil {
		return "", err
	}
	slices.SortFunc(edits, func(a, b edit) int { return b.start - a.start })
	for _, e := range edits {
		text = text[:e.start] + e.text + text[e.end:]
	}
	return text, nil
}

// Only decode words that require no environment, command, or glob expansion.
func literalShellPath(word *syntax.Word) string {
	literal := true
	syntax.Walk(word, func(node syntax.Node) bool {
		if !literal {
			return false
		}
		switch node := node.(type) {
		case *syntax.Word, nil:
		case *syntax.Lit:
			literal = !strings.HasPrefix(node.Value, "~") && !strings.ContainsAny(node.Value, "*?[{}")
		case *syntax.SglQuoted:
			literal = !node.Dollar
		case *syntax.DblQuoted:
			literal = !node.Dollar
			for _, part := range node.Parts {
				if _, ok := part.(*syntax.Lit); !ok {
					literal = false
					break
				}
			}
			return false
		default:
			literal = false
			return false
		}
		return literal
	})
	if !literal {
		return ""
	}
	value, _ := expand.Literal(nil, word)
	return value
}
