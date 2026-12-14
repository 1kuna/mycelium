package paged

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ConsumeLogs is the streaming client for the queue's canonical log
// response. Text fragments are provisional until complete. On a broken
// stream discard the unfinished row and request after the returned cursor.
func ConsumeLogs(src io.Reader, after int64, emit func(seq, attempt int64, text string, complete bool) error) (int64, error) {
	reader := bufio.NewReaderSize(src, PageSize/2)
	if !take(reader, "[") {
		return after, ErrCorrupt
	}
	for count := 0; ; count++ {
		next, err := reader.Peek(1)
		if err != nil {
			return after, io.ErrUnexpectedEOF
		}
		if next[0] == ']' {
			if !take(reader, "]\n") {
				return after, ErrCorrupt
			}
			if _, err := reader.ReadByte(); err != io.EOF {
				return after, ErrCorrupt
			}
			return after, nil
		}
		if count >= 1000 || count != 0 && !take(reader, ",") {
			return after, ErrCorrupt
		}
		seq, err := number(reader, `{"seq":`)
		if err != nil || seq <= after {
			return after, ErrCorrupt
		}
		attempt, err := number(reader, `"attempt":`)
		if err != nil || attempt < 0 || !take(reader, `"text":"`) {
			return after, ErrCorrupt
		}
		for {
			text, last, err := fragment(reader)
			if err != nil {
				return after, err
			}
			if last && !take(reader, `"}`) {
				return after, io.ErrUnexpectedEOF
			}
			if err := emit(seq, attempt, text, last); err != nil {
				return after, err
			}
			if last {
				break
			}
		}
		after = seq
	}
}

func take(r *bufio.Reader, want string) bool {
	part, err := r.Peek(len(want))
	if err != nil || string(part) != want {
		return false
	}
	r.Discard(len(want))
	return true
}

func number(r *bufio.Reader, prefix string) (int64, error) {
	if !take(r, prefix) {
		return 0, ErrCorrupt
	}
	digits, err := r.ReadSlice(',')
	if err != nil || len(digits) > 20 {
		return 0, ErrCorrupt
	}
	return strconv.ParseInt(string(digits[:len(digits)-1]), 10, 64)
}

// Decode a bounded JSON substring. Leave an incomplete escape or rune
// in the reader so it can be decoded intact in the next fragment.
func fragment(r *bufio.Reader) (string, bool, error) {
	p, err := r.Peek(r.Size())
	if len(p) == 0 {
		return "", false, io.ErrUnexpectedEOF
	}
	end, last := stringPrefix(p)
	if !last && (end == 0 || err != nil) {
		return "", false, io.ErrUnexpectedEOF
	}
	quoted := make([]byte, end+2)
	quoted[0], quoted[end+1] = '"', '"'
	copy(quoted[1:], p[:end])
	var text string
	if err := json.Unmarshal(quoted, &text); err != nil {
		return "", false, err
	}
	r.Discard(end)
	return text, last, nil
}

func stringPrefix(p []byte) (int, bool) {
	end := 0
	last := false
	for end < len(p) {
		i := bytes.IndexAny(p[end:], `\"`)
		if i < 0 {
			end = runePrefix(p)
			break
		}
		end += i
		if p[end] == '"' {
			last = true
			break
		}
		if end+1 >= len(p) {
			break
		}
		width := 2
		if p[end+1] == 'u' {
			width = 6
			if end+width <= len(p) && (p[end+2] == 'd' || p[end+2] == 'D') && bytes.IndexByte([]byte("89abAB"), p[end+3]) >= 0 {
				if end+width >= len(p) {
					break
				}
				if p[end+width] == '\\' {
					if end+width+1 == len(p) {
						break
					}
					if p[end+width+1] == 'u' {
						width += 6
					}
				}
			}
		}
		if end+width > len(p) {
			break
		}
		end += width
	}
	return end, last
}

// StringField projects a long string out of a flat JSON request. Return
// the original quoted span in the verified spool. The caller decodes the
// rest of the object with the ordinary strict decoder. Keep JSON token
// boundaries, including whitespace between two invalid adjacent numbers.
func StringField(src *io.SectionReader, check io.Writer, field string, limit int) ([]byte, *io.SectionReader, error) {
	input := &io.LimitedReader{R: io.TeeReader(src, check), N: src.Size()}
	r := bufio.NewReaderSize(input, PageSize)
	offset := func() int64 { return src.Size() - input.N - int64(r.Buffered()) }
	var meta bytes.Buffer
	var span *io.SectionReader
	var key string
	var value, space bool
	for {
		ch, err := r.ReadByte()
		if err == io.EOF {
			return meta.Bytes(), span, nil
		}
		if err != nil {
			return nil, nil, err
		}
		if meta.Len() >= limit {
			return nil, nil, busy("consumer metadata exceeds its page")
		}
		whitespace := ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n'
		if space && whitespace {
			continue
		}
		space = whitespace
		meta.WriteByte(ch)
		switch ch {
		case ':', ',':
			value = ch == ':'
		case '"':
			start := offset() - 1
			selected := value && strings.EqualFold(key, field)
			begin := meta.Len()
			for {
				part, last, err := fragment(r)
				if err != nil {
					return nil, nil, err
				}
				if !selected {
					raw, _ := json.Marshal(part)
					if meta.Len()+len(raw) > limit {
						return nil, nil, busy("consumer metadata exceeds its page")
					}
					meta.Write(raw[1 : len(raw)-1])
				}
				if last {
					break
				}
			}
			if !take(r, `"`) {
				return nil, nil, ErrCorrupt
			}
			if !value {
				key = string(meta.Bytes()[begin:])
			}
			meta.WriteByte('"')
			if selected {
				span = io.NewSectionReader(src, start, offset()-start)
			}
		}
	}
}

// CanonicalString emits the same escaped bytes as json.Marshal on the
// decoded string. Return one non-blank rune for presence validation.
func CanonicalString(src io.Reader, dst io.Writer) (string, error) {
	r := bufio.NewReaderSize(src, PageSize)
	if !take(r, `"`) {
		return "", ErrCorrupt
	}
	var witness string
	for {
		part, last, err := fragment(r)
		if err != nil {
			return "", err
		}
		if witness == "" {
			if text := strings.TrimSpace(part); text != "" {
				_, n := utf8.DecodeRuneInString(text)
				witness = text[:n]
			}
		}
		raw, _ := json.Marshal(part)
		if err := write(dst, raw[1:len(raw)-1]); err != nil {
			return "", err
		}
		if last {
			if !take(r, `"`) {
				return "", ErrCorrupt
			}
			if _, err := r.ReadByte(); err != io.EOF {
				return "", ErrCorrupt
			}
			return witness, nil
		}
	}
}
