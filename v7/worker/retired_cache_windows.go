package worker

import "context"

// Windows installations have no r6.77 worker caches to retire.
func (*worker) pruneR677Caches(context.Context) error { return nil }
