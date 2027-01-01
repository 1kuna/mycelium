package cli

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestReadLogTail(t *testing.T) {
	long := strings.Repeat("line without a newline ", 4000)
	for _, tc := range []struct {
		name   string
		lines  int
		chunks []string
		want   string
	}{
		{"empty", 2, nil, ""},
		{"zero", 0, []string{"old\n"}, ""},
		{"split lines", 2, []string{"old\nsec", "ond\nthird", "\n"}, "second\nthird\n"},
		{"empty last line", 1, []string{"old\n\n"}, "\n"},
		{"unfinished line", 1, []string{"old\nnew"}, "new"},
		{"fewer lines", 8, []string{"one\n", "two"}, "one\ntwo"},
		{"long line", 1, []string{"old\n", long, "\n"}, long + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			err := readLogTail(&out, tc.lines, func(w io.Writer) error {
				if f, ok := w.(*os.File); ok && runtime.GOOS != "windows" {
					if _, err := os.Stat(f.Name()); !os.IsNotExist(err) {
						t.Fatalf("scratch file still has a name while collecting logs: %v", err)
					}
				}
				for _, chunk := range tc.chunks {
					if _, err := fmt.Fprint(w, chunk); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil || out.String() != tc.want {
				t.Fatalf("tail returned %d bytes, want %d bytes, err %v", out.Len(), len(tc.want), err)
			}
		})
	}
}

func TestLogsTailFollowsFromInitialCursor(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, State: contract.StateRunning, Attempt: 1})
	for seq := int64(1); seq <= contract.LogPageRows; seq++ {
		f.logs[jobID] = append(f.logs[jobID], contract.Log{Seq: seq, Attempt: 1, Text: "old\n"})
	}
	f.logs[jobID] = append(f.logs[jobID],
		contract.Log{Seq: contract.LogPageRows + 1, Attempt: 1, Text: "middle\nlas"},
		contract.Log{Seq: contract.LogPageRows + 2, Attempt: 1, Text: "t\n"},
	)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--tail", "2"}, "middle\nlast\n"},
		{[]string{"--tail", "1", "--follow"}, "last\nlive\n"},
	} {
		f.finish = func(j *contract.Job) {
			j.State = contract.StateSucceeded
			f.logs[j.ID] = append(f.logs[j.ID], contract.Log{Seq: contract.LogPageRows + 3, Attempt: 1, Text: "live\n"})
		}
		out, diagnostic, code := runCLI(t, url, "", append([]string{"logs", jobID}, tc.args...)...)
		if code != 0 || out != tc.want {
			t.Fatalf("logs %v: exit %d, output %q, diagnostic %q", tc.args, code, out, diagnostic)
		}
	}
	for _, args := range [][]string{{"--tail", "-1"}, {"--tail", "1", "--after", "0"}} {
		_, diagnostic, code := runCLI(t, url, "", append([]string{"logs", jobID}, args...)...)
		if code == 0 || !strings.Contains(diagnostic, "logs --tail requires") {
			t.Fatalf("logs %v: exit %d, diagnostic %q", args, code, diagnostic)
		}
	}
}
