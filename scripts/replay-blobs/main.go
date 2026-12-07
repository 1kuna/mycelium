// replay-blobs prints one required frozen-bundle digest per line.
package main

import (
	"fmt"
	"log"
	"os"

	"mycelium/internal/myce"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./scripts/replay-blobs <private-sqlite-backup>")
		os.Exit(2)
	}
	digests, err := myce.ReplayBlobDigests(os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	for _, digest := range digests {
		if _, err := fmt.Fprintln(os.Stdout, digest); err != nil {
			log.Fatal(err)
		}
	}
}
