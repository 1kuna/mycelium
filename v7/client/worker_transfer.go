package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"

	"mycelium/v7/contract"
)

var _ contract.WorkerTransfer = (*Client)(nil)

func (c *Client) PublishEvidence(ctx context.Context, raw []byte) (contract.WorkerVersion, error) {
	var v contract.WorkerVersion
	err := c.do(ctx, request{method: http.MethodPost, path: "/api/workers/evidence", body: raw, singleAttempt: true}, &v)
	return v, err
}

func (c *Client) workerStream(ctx context.Context, path string, in any, dst io.Writer) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req := request{method: http.MethodPost, path: path, body: body, singleAttempt: true}
	return c.exchange(ctx, req, func(resp *http.Response) error {
		_, err := io.Copy(dst, resp.Body)
		return err
	})
}
func (c *Client) FetchPrefetch(ctx context.Context, r contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	var inputs contract.PrefetchInputs
	err := c.worker(ctx, "/api/workers/prefetch", r, &inputs)
	return inputs, err
}

func (c *Client) FetchLaunch(ctx context.Context, r contract.LaunchRequest, dst io.Writer) error {
	return c.workerStream(ctx, "/api/workers/launch", r, dst)
}
func (c *Client) FetchDetails(ctx context.Context, v contract.WorkerVersion, dst io.Writer) error {
	return c.workerStream(ctx, "/api/workers/details", v, dst)
}
func (c *Client) FetchDemand(ctx context.Context, v contract.DemandVersion, page int64) (contract.DemandReply, error) {
	var reply contract.DemandReply
	err := c.worker(ctx, "/api/workers/demand", contract.DemandPageRequest{Version: v, Page: page}, &reply)
	return reply, err
}
func (c *Client) ConfirmDemand(ctx context.Context, r contract.DemandRequest) (contract.DemandAnswer, error) {
	var reply contract.DemandAnswer
	err := c.worker(ctx, "/api/workers/demand/confirm", r, &reply)
	return reply, err
}

func (c *Client) QueueCluster(ctx context.Context) (contract.QueueCluster, error) {
	var response struct {
		Cluster contract.QueueCluster `json:"cluster"`
	}
	err := c.Call(ctx, "GET", "/api/ping", nil, &response)
	return response.Cluster, err
}
