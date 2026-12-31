package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func BenchmarkWaitWithLocalReceipts(b *testing.B) {
	b.Chdir(b.TempDir())
	args := []string{"wait", "--summary"}
	for i := range 2000 {
		dir := filepath.Join(".mycelium", "receipts", fmt.Sprintf("%064x", i))
		if err := os.MkdirAll(dir, 0700); err != nil {
			b.Fatal(err)
		}
		id := fmt.Sprintf("%032x", i)
		data := fmt.Sprintf(`{"job_id":%q,"source":{"changed":["src/train.py"]},"spec":{"run":{"command":["python","src/train.py"]},"outputs":{"model":"results"}}}`, id)
		if err := os.WriteFile(filepath.Join(dir, "receipt.json"), []byte(data), 0600); err != nil {
			b.Fatal(err)
		}
		if i >= 1800 {
			args = append(args, id)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request contract.WaitRequest
		if r.Method != http.MethodPost || r.URL.Path != "/api/wait" || json.NewDecoder(r.Body).Decode(&request) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var reply contract.WaitReply
		for _, id := range request.IDs {
			reply.Jobs = append(reply.Jobs, contract.WaitState{ID: id, State: contract.StateSucceeded, Revision: 1})
		}
		send(w, reply)
	}))
	defer server.Close()
	b.Setenv(contract.EnvQueue, server.URL)
	b.Setenv(contract.EnvToken, token)
	wantStderr := strings.Join(args[2:], " ") + " submitted uncommitted changes with no commit yet: 1 edited (src/train.py)\n"
	for b.Loop() {
		var stdout, stderr bytes.Buffer
		code := Main(args, strings.NewReader(""), &stdout, &stderr)
		if code != 0 || stdout.String() != "200 succeeded, 0 failed or cancelled\n" || stderr.String() != wantStderr {
			b.Fatalf("wait exit %d, stdout %q, source summary matches: %t", code, stdout.String(), stderr.String() == wantStderr)
		}
	}
}
