package localfs

import (
	"os"
	"strings"
)

func ReservationPathKey(_, target string) string { return strings.ToUpper(target) }

func Preallocate(*os.File, int64) (bool, error) { return false, nil }
