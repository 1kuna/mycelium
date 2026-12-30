//go:build darwin || linux

package dev

import (
	"bytes"
	"testing"
)

func TestDevSameBytesReplayKeepsNewerResult(t *testing.T) {
	useDevCLI(t)
	t.Chdir(t.TempDir())
	var out, notices bytes.Buffer
	code := Session(t.Context(), []string{"--workers", "1", "--", "sh", "-ec", `
mkdir project
cd project
git init -q
echo fixture > tracked
git add tracked
git -c user.name=Test -c user.email=test@example.invalid commit -qm fixture
run_old() {
  myce run --lock none --id-only --key old -- sh -ec 'echo older > answer.txt'
}
old=$(run_old)
new=$(myce run --lock none --id-only --key new -- sh -ec 'echo newer > answer.txt')
echo "old=$old new=$new"
myce wait "$new" --timeout 30s
test "$(cat answer.txt)" = newer
mv answer.txt ../newer.saved
replayed=$(run_old)
test "$replayed" = "$old"
mv ../newer.saved answer.txt
myce wait "$old" --timeout 30s
if [ "$(cat answer.txt)" != newer ]; then
  echo "same-byte replay overwrote newer result: $(cat answer.txt)" >&2
  exit 1
fi
test "$(cat ".mycelium/results/$old/answer.txt")" = older
`}, nil, &out, &notices)
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, &out, &notices)
	}
	t.Log(out.String())
}
