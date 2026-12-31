package cli

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestRunAndLogsExplainRetries(t *testing.T) {
	const memory = "memory stop: it needed more than the 1 GiB this try was limited to, so it runs again without that limit"
	const contact = "worker contact expired"
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, State: contract.StateRunning, Attempt: 1})
	f.keys["retry"] = jobID
	f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "first\n"}}
	polls := 0
	f.finish = func(j *contract.Job) {
		polls++
		switch polls {
		case 2:
			j.State = contract.StateQueued
			f.ledger[j.ID] = []contract.LedgerEntry{{Attempt: 1, Kind: "state", State: "queued", Reason: memory}}
		case 3:
			j.State, j.Attempt = contract.StateRunning, 2
		case 4:
			j.State, j.Attempt = contract.StateSucceeded, 3
			f.ledger[j.ID] = append(f.ledger[j.ID], contract.LedgerEntry{Attempt: 2, Kind: "state", State: "queued", Reason: contact})
			f.logs[j.ID] = append(f.logs[j.ID], contract.Log{Seq: 2, Attempt: 3, Text: "third\n"})
		}
	}
	out, diag, code := runCLI(t, url, "", "run", "--portable=false", "--key", "retry", "--", "true")
	if code != 0 || out != "first\nthird\n" || strings.Count(diag, memory) != 1 || strings.Count(diag, contact) != 1 {
		t.Fatalf("run: exit %d, stdout %q, stderr %q", code, out, diag)
	}
	out, diag, code = runCLI(t, url, "", "logs", jobID)
	if code != 0 || out != "first\n[attempt 3: "+contact+"]\nthird\n" || !strings.Contains(diag, "[attempt 2: "+memory+"]") {
		t.Fatalf("logs: exit %d, stdout %q, stderr %q", code, out, diag)
	}
	out, diag, code = runCLI(t, url, "", "logs", jobID, "--after", "1")
	if code != 0 || out != "[attempt 3: "+contact+"]\nthird\n" || strings.Contains(diag, memory) {
		t.Fatalf("resumed logs: exit %d, stdout %q, stderr %q", code, out, diag)
	}
}
