package localfs

import "errors"

func ExchangeDurable(_, _ string) error {
	return errors.New("atomic projection exchange unavailable on Windows")
}
