package carry

import (
	"fmt"
	"io"
)

func Host(stderr io.Writer) int {
	fmt.Fprintln(stderr, "myce: a Windows computer can't hold a movable command yet")
	return 125
}
