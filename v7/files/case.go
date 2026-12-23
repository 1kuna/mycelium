package files

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"path"
	"runtime"
	"strings"

	"golang.org/x/text/unicode/norm"

	"mycelium/v7/contract"
)

// oneCase refuses two names that a disk which ignores case would take for one,
// so that a job never works with the wrong one's contents. nil allows all.
type oneCase struct {
	seen  map[string]string
	cause contract.Cause
}

func newOneCase(class, code string) *oneCase {
	return &oneCase{map[string]string{}, contract.Cause{Operation: "input_staging", Class: class, Code: code}}
}

// namesFor watches the work folder of a Linux job on a machine that isn't one:
// Linux would keep both files, and so does the machine it goes to instead.
func namesFor(t contract.ExecutionTarget) *oneCase {
	if t.OS != "linux" || runtime.GOOS == "linux" {
		return nil
	}
	return newOneCase("host", contract.CauseGuestUnsuited)
}

// sharedNames watches a shared input, which jobs of every kind find here.
func sharedNames(guest bool) *oneCase {
	switch {
	case runtime.GOOS == "linux":
		return nil
	case guest:
		return newOneCase("host", contract.CauseGuestUnsuited)
	}
	return newOneCase("invalid", "")
}

func (c *oneCase) add(names ...string) error {
	if c == nil {
		return nil
	}
	for _, n := range names {
		for ; n != "." && n != "/"; n = path.Dir(n) {
			k := norm.NFC.String(strings.ToLower(n))
			if o, ok := c.seen[k]; ok && o != n {
				cause := c.cause
				cause.Reason = fmt.Sprintf("%s and %s would be one file on this machine's disk", o, n)
				return &contract.CauseError{Cause: cause}
			} else if ok {
				break
			}
			c.seen[k] = n
		}
	}
	return nil
}

func (c *oneCase) archive(at string, gz bool) error {
	if c == nil {
		return nil
	}
	tr, done, err := openArchive(at, gz)
	if err != nil {
		return err
	}
	defer done()
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if h.Typeflag == tar.TypeDir || h.Typeflag == tar.TypeReg || h.Typeflag == tar.TypeSymlink {
			if err := c.add(strings.TrimPrefix(path.Clean(h.Name), "./")); err != nil {
				return err
			}
		}
	}
}
