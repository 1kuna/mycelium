package core

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The queue and store use contract.Clock. The planner and learner take
// the decision time as input. Scan all source files, including other builds.
func TestClockLint(t *testing.T) {
	t.Parallel()
	for _, pkg := range []string{"core", "store", "plan", "learn"} {
		t.Run(pkg, func(t *testing.T) {
			dir := filepath.Join("..", pkg)
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range files {
				if !f.IsDir() && strings.HasSuffix(f.Name(), ".go") && !strings.HasSuffix(f.Name(), "_test.go") {
					checkClockSource(t, filepath.Join(dir, f.Name()))
				}
			}
		})
	}
}

func checkClockSource(t *testing.T, path string) {
	t.Helper()
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, path, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range file.Imports {
		pkg, _ := strconv.Unquote(spec.Path.Value)
		if pkg != "time" {
			continue
		}
		name := "time"
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name == "." {
			t.Errorf("%s uses a dot import for time", positions.Position(spec.Pos()))
			continue
		}
		for node := range ast.Preorder(file) {
			sel, ok := node.(*ast.SelectorExpr)
			if !ok {
				continue
			}
			x, ok := sel.X.(*ast.Ident)
			if !ok || x.Name != name || x.Obj != nil {
				continue
			}
			switch sel.Sel.Name {
			case "Now", "Sleep", "After", "Tick", "NewTicker", "NewTimer", "Since", "Until", "AfterFunc":
				t.Errorf("%s uses time.%s", positions.Position(sel.Pos()), sel.Sel.Name)
			}
		}
	}
}
