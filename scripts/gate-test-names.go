//go:build ignore

// List top-level functions in the test files that caused a Linux release
// check. Parse Go syntax so fixture strings and comments cannot count.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log"
	"os"
	"path/filepath"
)

func main() {
	for _, name := range os.Args[2:] {
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(os.Args[1], name), nil, parser.SkipObjectResolution)
		if err != nil {
			log.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				fmt.Println(fn.Name.Name)
			}
		}
	}
}
