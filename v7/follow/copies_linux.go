package follow

import (
	"errors"
	"os"
)

type lies struct{ off, n, at int64 }

var errNoClones = errors.New("this machine's disk can't say what changed in a file")

func cloneOpen(*os.File, string) (*os.File, error) { return nil, errNoClones }
func whereItLies(*os.File) ([]lies, error)         { return nil, errNoClones }
