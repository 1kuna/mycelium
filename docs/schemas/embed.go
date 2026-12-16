// Package schemas exposes published wire schemas to the conformance tests.
package schemas

import "embed"

// JobReplies contains the current published job reply schema.
//
//go:embed job-v2.schema.json
var JobReplies embed.FS
