package cli

import "context"

// JSON-only commands forward the queue's document directly to stdout.
func (a CLI) call(ctx context.Context, authority *Authority, method, path string, request any) error {
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	return c.Call(ctx, method, path, request, a.Out)
}
