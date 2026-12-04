// statusdoc prints the field inventory from the compiled Go status types.
package main

import (
	"fmt"
	"log"
	"os"

	"mycelium/internal/statusdoc"
)

func main() {
	if _, err := fmt.Fprintln(os.Stdout, statusdoc.Fields()); err != nil {
		log.Fatal(err)
	}
}
