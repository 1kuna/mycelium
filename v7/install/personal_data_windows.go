package install

import (
	"context"
	"errors"
)

func linkPersonalData(Layout, string) error {
	return errors.New("use the Windows app to choose worker storage")
}

func movePersonalData(context.Context, Layout, string) error {
	return errors.New("use the Windows app to move worker storage")
}
