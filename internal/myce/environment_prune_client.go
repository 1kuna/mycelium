package myce

import (
	"context"
	"errors"
	"os"
)

// PruneInstalledEnvironments consults the queue's reference fence before eviction.
func PruneInstalledEnvironments(ctx context.Context, config, joining, address, token, root string, apply bool) (*EnvironmentPruneReport, error) {
	if root == "" {
		worker, ok := ReadInstalledWorkerConfig(config)
		if !ok || worker.EnvironmentCache == "" {
			return nil, errors.New("worker env prune requires an installed worker config or --environment-cache")
		}
		root = worker.EnvironmentCache
	}
	// Typing the wrong cache path must not create a new empty cache.
	if st, err := os.Stat(root); err != nil {
		return nil, err
	} else if !st.IsDir() {
		return nil, errors.New("environment cache must be a directory")
	}
	authority := ClientAuthority{Config: config, Joining: joining}
	client, err := authority.Client(address, token)
	if err != nil {
		return nil, err
	}
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}
	cache := &EnvironmentCache{Root: root}
	report, err := cache.Prune(ctx, apply, func(ctx context.Context, key string) (bool, error) {
		var state struct {
			Referenced bool `json:"referenced"`
		}
		err := client.Call(ctx, "GET", "/api/environments/"+key+"/reference", nil, &state)
		return state.Referenced, err
	})
	return &report, err
}
