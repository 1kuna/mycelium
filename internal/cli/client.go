package cli

import (
	"context"
	"encoding/json"
	"io"

	"mycelium/internal/myce"
)

// Reuse installed trust even when credentials are supplied explicitly. A queue override
// changes only the endpoint, never removes installed trust.
func runClient(config, joining, address, token string) (myce.Client, error) {
	authority := myce.ClientAuthority{Config: config, Joining: joining}
	return authority.Client(address, token)
}

func printQueueResponse[T any](ctx context.Context, client myce.Client, method, path string, body any, out io.Writer) error {
	var reply T
	if err := client.Call(ctx, method, path, body, &reply); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(reply)
}
