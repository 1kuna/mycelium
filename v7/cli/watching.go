package cli

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

var sessionUUID = regexp.MustCompile(`(?i)^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// A child can inherit any of these IDs. Keep all of them in the identity
// while showing just one session label.
func maintenanceOwner() string {
	var identity strings.Builder
	var display string
	count := 0
	for _, candidate := range []struct{ env, label string }{
		{"T3CODE_THREAD_ID", "T3"},
		{"CODEX_THREAD_ID", "Codex"},
		{"CLAUDE_CODE_SESSION_ID", "Claude"},
		{"CODEX_SESSION_ID", "Codex"},
	} {
		id := os.Getenv(candidate.env)
		if id == "" {
			continue
		}
		uuid := sessionUUID.MatchString(id)
		if uuid {
			id = strings.ToLower(id)
		}
		fmt.Fprintf(&identity, "%s=%q\n", candidate.env, id)
		count++
		if display == "" {
			if uuid {
				display = candidate.label + " " + id
			} else {
				// Launcher IDs can include task names or paths.
				digest := sha256.Sum256([]byte(id))
				display = fmt.Sprintf("%s session %x", candidate.label, digest[:8])
			}
		}
	}
	if count > 1 {
		digest := sha256.Sum256([]byte(identity.String()))
		return fmt.Sprintf("%s (%x)", display, digest[:8])
	}
	return display
}

// An agent that has a command waiting for a job hears how it ends, so another
// look tells it nothing. Each wait holds a shared lock on a file named for the
// job and the agent's session. The system drops the lock with the process.

func watchFile(id string) string {
	cache, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	if session := agentSession(); session != "" {
		return filepath.Join(cache, "mycelium", "waits", id+"-"+session)
	}
	return ""
}

// Only the harness knows what a session is. A person has none.
func agentSession() string {
	for _, name := range []string{"CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "T3CODE_THREAD_ID"} {
		if session := os.Getenv(name); session != "" {
			digest := sha256.Sum256([]byte(session))
			return fmt.Sprintf("%x", digest[:8])
		}
	}
	return ""
}

// watching notes that this command waits for a job until release is called.
// It is a courtesy to status, so a wait goes on without it.
func watching(id string) (release func()) {
	name := watchFile(id)
	if name == "" || os.MkdirAll(filepath.Dir(name), 0o700) != nil {
		return func() {}
	}
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return func() {}
	}
	if localfs.TrySharedLock(f) != nil {
		f.Close()
		return func() {}
	}
	return func() {
		f.Close()
		watched(id) // removes the file if no other wait has it
	}
}

// watched reports whether a command of this session waits for the job.
func watched(id string) bool {
	f, err := os.OpenFile(watchFile(id), os.O_RDWR, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	if err := localfs.TryLock(f); err != nil {
		return localfs.LockBusy(err)
	}
	os.Remove(f.Name())
	return false
}

// waitAdvice tells the reader of an open job's status how to hear the end.
func waitAdvice(ctx context.Context, open []string) string {
	var heard, alone []string
	for _, id := range open {
		if watched(id) {
			heard = append(heard, id)
		} else {
			alone = append(alone, id)
		}
	}
	var parts []string
	if len(heard) > 0 {
		parts = append(parts, "Your waiting command will report "+strings.Join(heard, " ")+" when it ends or needs you. No need to check again.")
	}
	if len(alone) > 0 {
		parts = append(parts, "To hear when it ends, run this once in the background: "+recoveryCommand(ctx, append([]string{"myce", "wait"}, alone...)...))
	}
	return strings.Join(parts, "\n")
}

// stillWaiting counts the jobs a wait has left, and explains a lone one.
func stillWaiting(open map[string]contract.WaitState) string {
	counts := map[string]int{}
	for _, w := range open {
		if len(open) == 1 {
			return waitLine(w)
		}
		counts[displayState(w.State)]++
	}
	var parts []string
	for _, state := range slices.Sorted(maps.Keys(counts)) {
		parts = append(parts, fmt.Sprintf("%d %s", counts[state], state))
	}
	return "Waiting for " + strings.Join(parts, ", ")
}

// cutShort is what a wait knew when its time ran out.
func cutShort(succeeded []string, ended []outcome, open map[string]contract.WaitState) string {
	if len(open) == 0 {
		return ""
	}
	done := ""
	if len(succeeded)+len(ended) > 0 {
		done = clauses("\n", fmt.Sprintf("%d succeeded, %d failed or cancelled so far", len(succeeded), len(ended)), strings.Join(outcomeLines(ended), "\n"))
	}
	return clauses("\n", done, stillWaiting(open))
}

// waitAgain repeats the original IDs and mode even if the first snapshot or
// result download was interrupted. Keep private values in the original call.
func waitAgain(ctx context.Context, f *flag.FlagSet) string {
	again := "Repeat the same wait in the background"
	if isSet(f, "timeout") {
		again += " without --timeout"
	}
	args := []string{"myce", "wait"}
	private := false
	f.Visit(func(o *flag.Flag) {
		switch o.Name {
		case "summary", "verbose":
			if o.Value.String() == "true" {
				args = append(args, "--"+o.Name)
			}
		case "out":
			args = append(args, "--out="+o.Value.String())
		case "timeout", "queue", "config", "joining-file", "token":
		default:
			private = true
		}
	})
	for _, id := range f.Args() {
		if !simpleWord.MatchString(id) || strings.HasPrefix(id, "-") {
			private = true
		}
	}
	if command := connectionCommand(ctx, append(args, f.Args()...)...); !private && command != "" {
		return again + ": " + command
	}
	return again + "."
}
