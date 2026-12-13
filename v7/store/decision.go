package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
)

// The checksum covers the version, length-prefixed batch metadata and a
// sequence of binary objects. The metadata names cell bytes and the outcome
// by SHA-256. A row and its change record therefore share one object.
// Version 1 is distinct from the opening '{' of an older inline JSON batch.
const decisionVersion = 1

var (
	ErrDecisionTooLarge = errors.New("shared: decision exceeds the encoded append limit")
	errInvalidDecision  = errors.New("store: invalid binary decision")
)

type digest = [sha256.Size]byte

type fileSpan struct {
	start, end int
	sum        digest
}

type decisionObject struct {
	data    []byte
	decoded int // nonzero for a base64 string to store as raw bytes
	files   []fileSpan
}

type decisionEncoder struct {
	seen    map[digest]bool
	objects []decisionObject
	scratch [32 << 10]byte
}

// A single traversal defines the byte fields on both encode and decode.
// Other metadata, including SQLite storage classes and numeric bits, keeps
// the existing batch schema.
func (b *writeBatch) mapBytes(f func([]byte) ([]byte, error)) error {
	var err error
	b.Receipt.Outcome, err = f(b.Receipt.Outcome)
	if err != nil {
		return err
	}
	for _, effect := range b.Effects {
		for i := range effect.Values {
			c := &effect.Values[i]
			if len(c.Bytes) != 0 {
				c.Bytes, err = f(c.Bytes)
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

var strictBase64 = base64.StdEncoding.Strict()

// Identify canonical JSON byte strings without decoding or re-marshalling
// the surrounding row. Re-encoding must reproduce every original byte.
func (e *decisionEncoder) file(data []byte) (digest, bool) {
	if len(data) == 0 || len(data)%4 != 0 || bytes.IndexAny(data, "\r\n") >= 0 ||
		bytes.IndexByte(data[:len(data)-2], '=') >= 0 {
		return digest{}, false
	}
	h := sha256.New()
	n, err := io.CopyBuffer(h, base64.NewDecoder(strictBase64, bytes.NewReader(data)), e.scratch[:])
	if err != nil || strictBase64.EncodedLen(int(n)) != len(data) {
		return digest{}, false
	}
	sum := digest(h.Sum(nil))
	if !e.seen[sum] {
		e.seen[sum] = true
		e.objects = append(e.objects, decisionObject{data: data, decoded: int(n)})
	}
	return sum, true
}

func (e *decisionEncoder) intern(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}
	sum := sha256.Sum256(data)
	if !e.seen[sum] {
		obj := decisionObject{data: data}
		for pos := 0; pos < len(data); {
			i := bytes.IndexByte(data[pos:], '"')
			if i < 0 {
				break
			}
			start := pos + i + 1
			pos = start
			if start > 1 && data[start-2] != ':' && data[start-2] != '[' && data[start-2] != ',' {
				continue
			}
			j := bytes.IndexByte(data[start:], '"')
			if j < 0 {
				break
			}
			end := start + j
			if key, ok := e.file(data[start:end]); ok {
				obj.files = append(obj.files, fileSpan{start, end, key})
				pos = end + 1
			}
		}
		e.seen[sum] = true
		e.objects = append(e.objects, obj)
	}
	return sum[:], nil
}

// The high bit distinguishes a row of literal runs interleaved with file
// digests from raw bytes. The low bits give the exact reconstructed length.
const packedRow uint32 = 1 << 31

func (b *writeBatch) encodeDecision(limit int) ([]byte, error) {
	e := decisionEncoder{seen: make(map[digest]bool)}
	if err := b.mapBytes(e.intern); err != nil {
		return nil, err
	}
	meta, err := json.Marshal(b)
	if err != nil {
		return nil, err
	}
	size := sha256.Size + 1 + 4 + len(meta)
	for _, obj := range e.objects {
		if obj.decoded != 0 {
			size += 4 + obj.decoded
			continue
		}
		size += 4 + len(obj.data)
		if len(obj.files) != 0 {
			size += 4 // trailing literal
			for _, f := range obj.files {
				size += 4 + sha256.Size - (f.end - f.start)
			}
		}
	}
	if size > limit {
		return nil, ErrDecisionTooLarge
	}
	// Allocate exactly once. Decode each distinct file directly into its
	// final location, even when dozens of recipes name the same lock.
	out := make([]byte, sha256.Size, size)
	out = append(out, decisionVersion)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(meta)))
	out = append(out, meta...)
	for _, obj := range e.objects {
		switch {
		case obj.decoded != 0:
			out = binary.LittleEndian.AppendUint32(out, uint32(obj.decoded))
			start := len(out)
			out = out[:start+obj.decoded]
			if n, err := strictBase64.Decode(out[start:], obj.data); err != nil || n != obj.decoded {
				return nil, errInvalidDecision
			}
		case len(obj.files) == 0:
			out = binary.LittleEndian.AppendUint32(out, uint32(len(obj.data)))
			out = append(out, obj.data...)
		default:
			out = binary.LittleEndian.AppendUint32(out, uint32(len(obj.data))|packedRow)
			pos := 0
			for _, f := range obj.files {
				out = binary.LittleEndian.AppendUint32(out, uint32(f.start-pos))
				out = append(out, obj.data[pos:f.start]...)
				out = append(out, f.sum[:]...)
				pos = f.end
			}
			out = binary.LittleEndian.AppendUint32(out, uint32(len(obj.data)-pos))
			out = append(out, obj.data[pos:]...)
		}
	}
	sum := sha256.Sum256(out[sha256.Size:])
	copy(out, sum[:])
	return out, nil
}

func (b *writeBatch) decodeDecision(data []byte) error {
	if len(data) < sha256.Size+5 || data[sha256.Size] != decisionVersion ||
		sha256.Sum256(data[sha256.Size:]) != digest(data) {
		return errInvalidDecision
	}
	data = data[sha256.Size+1:]
	n := binary.LittleEndian.Uint32(data)
	data = data[4:]
	if uint64(n) > uint64(len(data)) || json.Unmarshal(data[:n], b) != nil {
		return errInvalidDecision
	}
	if err := b.validateHeader(); err != nil {
		return err
	}
	data = data[n:]
	objects := make(map[digest][]byte)
	for len(data) > 0 {
		if len(data) < 4 {
			return errInvalidDecision
		}
		header := binary.LittleEndian.Uint32(data)
		data = data[4:]
		size := int(header &^ packedRow)
		var value []byte
		if header&packedRow == 0 {
			if size > len(data) {
				return errInvalidDecision
			}
			value, data = data[:size:size], data[size:]
		} else {
			var err error
			value, data, err = expandRow(data, size, objects)
			if err != nil {
				return err
			}
		}
		objects[sha256.Sum256(value)] = value
	}
	return b.mapBytes(func(key []byte) ([]byte, error) {
		if len(key) == 0 {
			return key, nil
		}
		if len(key) != sha256.Size || objects[digest(key)] == nil {
			return nil, errInvalidDecision
		}
		return objects[digest(key)], nil
	})
}

// Validate all lengths and digest references before allocating the one
// SQLite row buffer shared by the data and change effects.
func expandRow(data []byte, size int, objects map[digest][]byte) ([]byte, []byte, error) {
	// SQLite's default maximum string or BLOB length.
	if size == 0 || size > 1_000_000_000 {
		return nil, nil, errInvalidDecision
	}
	type run struct{ literal, file []byte }
	var runs []run
	remaining := size
	for remaining > 0 {
		if len(data) < 4 {
			return nil, nil, errInvalidDecision
		}
		n := binary.LittleEndian.Uint32(data)
		data = data[4:]
		if uint64(n) > uint64(min(len(data), remaining)) {
			return nil, nil, errInvalidDecision
		}
		literal := data[:n]
		data = data[n:]
		remaining -= int(n)
		var file []byte
		if remaining > 0 {
			if len(data) < sha256.Size {
				return nil, nil, errInvalidDecision
			}
			file = objects[digest(data)]
			data = data[sha256.Size:]
			remaining -= strictBase64.EncodedLen(len(file))
			if len(file) == 0 || remaining <= 0 {
				return nil, nil, errInvalidDecision
			}
		}
		runs = append(runs, run{literal, file})
	}
	value := make([]byte, 0, size)
	for _, run := range runs {
		value = append(value, run.literal...)
		value = strictBase64.AppendEncode(value, run.file)
	}
	return value, data, nil
}
