package contract

import (
	"bytes"
	"errors"
	"fmt"
	"os"
)

// AppendApart adds a piece to a LogApartFile, before it is written to the log.
func AppendApart(path string, at, n int64) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, at, n)
	return errors.Join(err, f.Close())
}

// ApartBefore counts the bytes before end that are in a piece of file, a
// LogApartFile's content, or among the first began.
func ApartBefore(file []byte, began, end int64) (int64, error) {
	n, done := began, began // pieces are in order; one that starts over takes the rest
	for l := range bytes.Lines(file) {
		var at, size int64
		if _, err := fmt.Sscan(string(l), &at, &size); err != nil {
			return 0, fmt.Errorf("the log's own pieces: %w", err)
		}
		to := min(at+size, end)
		if size < 0 {
			to = end
		}
		if from := max(at, done); to > from {
			n, done = n+to-from, to
		}
	}
	return n, nil
}
