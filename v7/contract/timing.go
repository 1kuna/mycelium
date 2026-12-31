package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// AttemptTiming is a shadow-learning receipt. Durations that were not
// observed are zero. Restore is excluded from Setup when it was measured.
type AttemptTiming struct {
	TimingWork
	Inputs, Program                         WorkKey
	Run, Setup, Release, Restore            time.Duration
	InputBytes, TransferBytes, RestoreBytes uint64
	Resuming, SaveOnStop                    bool
}

type TimingWork struct {
	Project string
	Tool    WorkKey
}

// TimingWork excludes private and production workloads from shared learning.
// Tool identity is the executable token only. Recipe keys retain the finer
// distinctions, and shell strings are never parsed as commands here.
func (s Spec) TimingWork() TimingWork {
	if s.Project == "" || s.WorkerData == WorkerDataEphemeral || s.EffectiveClass() == "production" || s.Pipeline != nil {
		return TimingWork{}
	}
	argv := s.Run.Command
	if s.Execution != nil {
		argv = s.Execution.Main.Command
	}
	var tool WorkKey
	if len(argv) > 0 {
		digest := sha256.Sum256([]byte(argv[0]))
		tool = WorkKey(hex.EncodeToString(digest[:]))
	}
	return TimingWork{Project: s.Project, Tool: tool}
}
