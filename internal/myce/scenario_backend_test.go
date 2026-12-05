package myce_test

import (
	"path/filepath"
	"testing"

	"mycelium/internal/myce"
	"mycelium/internal/scenario"
)

func TestScenario(t *testing.T) {
	scenario.Run(t, item4ScenarioTrace(t, openScenarioQueue))
}

func openScenarioQueue(root string, clock *scenario.Clock) (scenario.Backend, error) {
	queue, err := myce.Open(filepath.Join(root, "state", "queue.db"), filepath.Join(root, "checkpoints"), clock,
		myce.WithCheckpointAvailability(func() bool { return true }),
		myce.WithFileStore(filepath.Join(root, "files"), 1<<30, true))
	if err != nil {
		return scenario.Backend{}, err
	}
	return scenario.Backend{
		Handler: myce.API{Queue: queue, Token: scenario.Token}.Handler(),
		Tick:    queue.Tick, Close: queue.Close,
	}, nil
}
