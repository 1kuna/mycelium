// statusdoc prints the status field inventory as Markdown.
package main

import (
	"fmt"
	"log"

	"mycelium/internal/statusdoc"
)

func main() {
	if _, err := fmt.Print(statusdoc.Fields()); err != nil {
		log.Fatal(err)
	}
}
