package client

import (
	"context"

	"mycelium/v7/contract"
)

func (c *Client) FetchPrefetch(ctx context.Context, r contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	var inputs contract.PrefetchInputs
	err := c.worker(ctx, "/api/workers/prefetch", r, &inputs)
	return inputs, err
}

func (c *Client) QueueCluster(ctx context.Context) (contract.QueueCluster, error) {
	var response struct {
		Cluster contract.QueueCluster `json:"cluster"`
	}
	err := c.Call(ctx, "GET", "/api/ping", nil, &response)
	return response.Cluster, err
}
