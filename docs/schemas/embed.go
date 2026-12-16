// Package schemas exposes published wire schemas to the conformance tests.
package schemas

import "embed"

// Replies contains published schemas used for current consumer replies.
//
//go:embed job-v2.schema.json cancel-ack-v1.schema.json disk-volume-v1.schema.json job-ledger-v1.schema.json status-jobs-page-v1.schema.json
var Replies embed.FS
