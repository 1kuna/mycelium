//go:build darwin || linux

package dev

import (
	"bytes"
	"testing"
)

func TestDevConflictingReplayKeepsAcceptedReceipt(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, notices bytes.Buffer
	code := Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
mkdir project
cd project
git init -q
echo original > input.txt
git add input.txt
git -c user.name=Test -c user.email=test@example.invalid commit -qm fixture
run() {
  myce run --lock none --key one --id-only -- sh -ec 'cat input.txt > answer.txt'
}
job=$(run)
echo "first submission $job"
echo different > input.txt
if run > ../second 2> ../rejected; then
  echo "changed source was accepted under the same key" >&2
  exit 1
fi
grep -F submission_key_conflict ../rejected
myce wait "$job" --timeout 30s
if [ ! -f answer.txt ]; then
  myce result "$job" --out recovered >&2
  echo "accepted result is fetchable but the checkout lost its receipt: $(cat recovered/answer.txt)" >&2
  exit 1
fi
test "$(cat answer.txt)" = original
test "$(cat input.txt)" = different
`}, nil, &out, &notices)
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, &out, &notices)
	}
	t.Log(out.String())
}
