package core

import (
	"log"
	"time"

	"mycelium/v7/internal/paged"
)

type exclusionCount struct {
	families, members, blockingMembers int
}

type retentionSummary struct {
	families, members int
	excluded          map[string]exclusionCount
	ages              map[string]int
}

var exclusionReasons = [...]string{"not_terminal", "finished_at_or_after_cutoff", "live_reference", "attempts_or_receipts", "other"}
var finishAges = [...]string{"under_1d", "1d_to_7d", "7d_to_14d", "14d_to_30d", "30d_or_older", "unknown"}

func finishAge(age time.Duration) string {
	const day = 24 * time.Hour
	switch {
	case age < 0:
		return "unknown"
	case age < day:
		return "under_1d"
	case age < RecordRetention:
		return "1d_to_7d"
	case age < 14*day:
		return "7d_to_14d"
	case age < 30*day:
		return "14d_to_30d"
	default:
		return "30d_or_older"
	}
}

// Every visible row belongs to its declared parent or its own family.
// Reasons can overlap within a family. Each member has at most one direct
// blocker, using the same order as the detachment eligibility check.
func summarizeRetention(image *retentionControl, witnesses map[int64]string, cutoff time.Time, detachable, uncertain map[string]bool) retentionSummary {
	now := cutoff.Add(RecordRetention)
	groups := make(map[string][]int64)
	for row, fact := range image.jobs {
		j := fact.job
		id := j.Parent
		if id == "" {
			id = j.ID
		}
		groups[id] = append(groups[id], row)
	}
	s := retentionSummary{
		families: len(groups), members: len(image.jobs),
		excluded: make(map[string]exclusionCount), ages: make(map[string]int),
	}
	for id, rows := range groups {
		terminal, known := true, true
		var latest time.Time
		blockers := make(map[string]int)
		structural := uncertain[id]
		for _, row := range rows {
			fact := image.jobs[row]
			j := fact.job
			terminal = terminal && j.State.Terminal()
			if j.FinishedAt == nil || j.FinishedAt.IsZero() || fact.invalid != nil {
				known = false
			} else if j.FinishedAt.After(latest) {
				latest = *j.FinishedAt
			}
			if !detachable[id] {
				reason, err := image.expiryBlocker(row, j.Parent, cutoff, witnesses)
				if err != nil {
					reason = "other"
				}
				if reason != "" {
					blockers[reason]++
				}
				structural = structural || uncertain[j.ID]
			}
		}
		if terminal {
			bucket := "unknown"
			if known {
				bucket = finishAge(now.Sub(latest))
			}
			s.ages[bucket]++
		}
		if detachable[id] {
			continue
		}
		if _, recorded := blockers["other"]; !recorded && (structural || len(blockers) == 0) {
			// A family-level blocker may have no single responsible member.
			blockers["other"] = 0
		}
		for reason, members := range blockers {
			n := s.excluded[reason]
			n.families++
			n.members += len(rows)
			n.blockingMembers += members
			s.excluded[reason] = n
		}
	}
	return s
}

func (s retentionSummary) report(root paged.Root) {
	for _, reason := range exclusionReasons {
		n := s.excluded[reason]
		log.Printf("queue retention report: root=%x phase=exclusions reason=%s families=%d members=%d blocking_members=%d",
			root.Digest, reason, n.families, n.members, n.blockingMembers)
	}
	for _, bucket := range finishAges {
		log.Printf("queue retention report: root=%x phase=finish-age age=%s families=%d", root.Digest, bucket, s.ages[bucket])
	}
}
