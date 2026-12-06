package myce

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"
)

// Queue decisions must be reproducible under the fake clock. Inspect the
// Queue methods wherever declared, and helpers in queue, placement and
// scheduling files. Host telemetry and OS timeout code outside that scope
// have their own clocks.
func TestQueueClockSource(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		uses, err := queueWallClockUses(name, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, use := range uses {
			t.Error(use)
		}
	}
}

// These time.Now calls measure elapsed I/O or set a kernel deadline.
// time.Sleep has no exemptions.
var queueClockExceptions = map[string]map[string]int{
	"queue_http_request.go":   {"measureRequests": 1, "measure": 1},
	"queue_mutex.go":          {"enter": 1},
	"queue_shutdown.go":       {"shutdownRequests": 1},
	"queue_wal_checkpoint.go": {"checkpointQueueWAL": 2},
}

func queueWallClockUses(name string, source any) ([]string, error) {
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, name, source, 0)
	if err != nil {
		return nil, err
	}

	timeImports := make(map[string]*ast.ImportSpec)
	for _, imp := range file.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if path != "time" {
			continue
		}
		alias := "time"
		if imp.Name != nil {
			alias = imp.Name.Name
		}
		timeImports[alias] = imp
	}
	if len(timeImports) == 0 {
		return nil, nil
	}

	scoped := strings.HasPrefix(name, "queue") || strings.HasPrefix(name, "schedul") ||
		strings.Contains(name, "placement") || strings.HasPrefix(name, "planner")
	var problems []string
	for _, decl := range file.Decls {
		fn, isFunc := decl.(*ast.FuncDecl)
		if !scoped && (!isFunc || !queueReceiver(fn)) {
			continue
		}
		if dot := timeImports["."]; dot != nil {
			return []string{fmt.Sprintf("%s: use a named time import in queue and scheduling code", files.Position(dot.Pos()))}, nil
		}

		exemptNow := 0
		if isFunc {
			exemptNow = queueClockExceptions[name][fn.Name.Name]
		}
		ast.Inspect(decl, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			if !ok || (selector.Sel.Name != "Now" && selector.Sel.Name != "Sleep") {
				return true
			}
			pkg, ok := selector.X.(*ast.Ident)
			// The parser resolves locals and parameters. A local shadowing
			// time is not the imported wall-clock package.
			if !ok || timeImports[pkg.Name] == nil || pkg.Obj != nil {
				return true
			}
			if selector.Sel.Name == "Now" && exemptNow > 0 {
				exemptNow--
				return true
			}
			problems = append(problems, fmt.Sprintf("%s: time.%s bypasses the injected queue Clock",
				files.Position(selector.Pos()), selector.Sel.Name))
			return true
		})
	}
	return problems, nil
}

func queueReceiver(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return false
	}
	receiver := fn.Recv.List[0].Type
	if pointer, ok := receiver.(*ast.StarExpr); ok {
		receiver = pointer.X
	}
	ident, ok := receiver.(*ast.Ident)
	return ok && ident.Name == "Queue"
}

func TestQueueClockLintPolicy(t *testing.T) {
	tests := []struct {
		name, file, source string
		want               int
	}{
		{"aliased scheduling clock", "schedule.go", `import wall "time"; func decide() { _ = wall.Now() }`, 1},
		{"deferred wall clock", "placement_plan.go", `import "time"; var decideAt = time.Now`, 1},
		{"queue method in another file", "jobs.go", `import "time"; func (q *Queue) set() { time.Sleep(123) }`, 1},
		{"dot import", "queue.go", `import . "time"; func decide() { _ = Now() }`, 1},
		{"injected clock", "queue.go", `import "time"; func (q *Queue) set() time.Time { return q.clock.Now() }`, 0},
		{"shadowed name", "queue.go", `import "time"; func set(time fakeClock) { _ = time.Now() }`, 0},
		{"OS measurement", "worker.go", `import "time"; func measure() { _ = time.Now() }`, 0},
		{"narrow exception", "queue_shutdown.go", `import "time"; func (q *Queue) shutdownRequests() {
			_ = time.Now(); _ = time.Now(); time.Sleep(123)
		}`, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := queueWallClockUses(tt.file, "package myce; "+tt.source)
			if err != nil || len(got) != tt.want {
				t.Fatalf("wall-clock findings %v, error %v, want %d findings", got, err, tt.want)
			}
		})
	}
}
