//go:build !darwin

package install

import (
	"context"
	"errors"
	"io"
)

func dedicateCmd(context.Context, []string, io.Writer, io.Writer) error {
	return errors.New("myce dedicate supports Macs only so far")
}
