package myce

import (
	"testing"
)

func fakeExtension(t testing.TB) Extension {
	t.Helper()
	files := map[string][]byte{
		"extension.yaml": []byte(`name: sample
version: '1'
purpose: Test real commands with fake resources.
platforms: [fake]
kinds: [sample]
program_types: [sample-script]
memory_gb: 1
host_memory_gb: 0.1
resumable: true
run: [sh, '{extension}/run.sh']
check: [sh, check.sh]
baselines:
  kind:sample:
    input: baseline/input
    output: baseline/output
    measure: numeric
    absolute: 0.01
    native: fake native fixture, not hardware qualification
    variation: fixture repeated outputs differ by at most 0.01
  program:sample-script:
    input: baseline/input
    output: baseline/output
    measure: numeric
    absolute: 0.01
    native: fake native fixture, not hardware qualification
    variation: fixture repeated outputs differ by at most 0.01
`),
		"check.sh": []byte(`test -z "$MYCE_TOKEN" || exit 99
cat "$MYCE_CHECK_INPUT" > "$MYCE_CHECK_OUTPUT"
`),
		"run.sh": []byte(`test -z "$MYCE_TOKEN" || exit 99
test "$MYCE_DEVICE" = cpu || exit 98
if test "$MYCE_WORK" = program:sample-script; then exec sh "$@"; fi
cat input > output
`),
		"baseline/input": []byte("[1,2]\n"), "baseline/output": []byte("[1,2]\n")}
	e, err := extensionFromFiles(files)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// Re-authoring/installing a frozen fixture uses the same digest fetch as workers;
// retained queue records deliberately contain no bundle bytes.
func registeredExtension(t *testing.T, q *Queue, key string) Extension {
	t.Helper()
	e, err := q.extensionByDigest(q.s.Extensions[key].Digest)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
