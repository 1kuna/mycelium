package cli

import (
	"bytes"
	"io"
	"os"
)

// readLogTail stages only the initial read. The paged API reads forward, and a
// single line can span arbitrarily many pages. A temporary file keeps the tail
// exact without keeping the history or a long line in memory.
func readLogTail(out io.Writer, lines int, read func(io.Writer) error) error {
	if lines == 0 {
		return read(io.Discard)
	}
	f, err := os.CreateTemp("", "myce-log-tail-*")
	if err != nil {
		return err
	}
	// Unlink before writing logs so an abrupt exit leaves no copy.
	// Windows may require closing the file before removing its name.
	if err := os.Remove(f.Name()); err != nil {
		defer os.Remove(f.Name())
	}
	defer f.Close()
	if err := read(f); err != nil {
		return err
	}
	size, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	start, err := logTailStart(f, size, lines)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, io.NewSectionReader(f, start, size-start))
	return err
}

func logTailStart(f io.ReaderAt, size int64, lines int) (int64, error) {
	var buf [32 << 10]byte
	for end := size; end > 0; {
		start := max(0, end-int64(len(buf)))
		block := buf[:end-start]
		if _, err := f.ReadAt(block, start); err != nil {
			return 0, err
		}
		// A newline at EOF terminates the last line. There is no empty
		// line after it to count.
		if end == size && block[len(block)-1] == '\n' {
			block = block[:len(block)-1]
		}
		for {
			i := bytes.LastIndexByte(block, '\n')
			if i < 0 {
				break
			}
			lines--
			if lines == 0 {
				return start + int64(i) + 1, nil
			}
			block = block[:i]
		}
		end = start
	}
	return 0, nil
}
