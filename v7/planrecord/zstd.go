package planrecord

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"

	"github.com/klauspost/compress/zstd"
)

const (
	zstdMagic    = "\x28\xb5\x2f\xfd"
	zstdFormat   = "mycelium-replay-3"
	recordWindow = 64 << 20
)

// A segment shares compression history, with a flush after each length- and
// checksum-framed payload. When the last write is torn, earlier passes remain
// readable without needing the segment's footer.
type captureEncoder struct {
	buf    bytes.Buffer
	limit  boundedWriter
	stream *zstd.Encoder
}

func (e *captureEncoder) bound(budget int64) {
	e.buf.Reset()
	e.limit = boundedWriter{out: &e.buf, left: budget}
}

func (e *captureEncoder) encode(data []byte, newSegment bool) error {
	if newSegment {
		if e.stream == nil {
			stream, err := zstd.NewWriter(&e.limit, zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderLevel(zstd.SpeedBetterCompression), zstd.WithWindowSize(recordWindow))
			if err != nil {
				return err
			}
			e.stream = stream
		} else {
			e.stream.Reset(&e.limit)
		}
		if _, err := io.WriteString(e.stream, zstdFormat); err != nil {
			return err
		}
	}
	header := captureHeader(data)
	if _, err := e.stream.Write(header[:]); err != nil {
		return err
	}
	if _, err := e.stream.Write(data); err != nil {
		return err
	}
	return e.stream.Flush()
}

func captureHeader(data []byte) [12]byte {
	var header [12]byte
	binary.LittleEndian.PutUint32(header[:4], uint32(len(data)))
	binary.LittleEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(data))
	binary.LittleEndian.PutUint32(header[8:], crc32.ChecksumIEEE(header[:8]))
	return header
}

type zstdCapture struct {
	*zstd.Decoder
}

func readZstd(in io.Reader) (*Decoder, io.Closer, error) {
	stream, err := zstd.NewReader(in, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(recordWindow))
	if err != nil {
		return nil, nil, err
	}
	d := &Decoder{packed: &zstdCapture{stream}}
	var version [len(zstdFormat)]byte
	if _, err := io.ReadFull(stream, version[:]); err != nil {
		if err := d.end(err); !errors.Is(err, io.EOF) {
			_ = d.Close()
			return nil, nil, err
		}
		return d, d, nil
	}
	if string(version[:]) != zstdFormat {
		_ = d.Close()
		return nil, nil, errors.New("unsupported plan recording format")
	}
	return d, d, nil
}

func (d *zstdCapture) next() ([]byte, error) {
	var header [12]byte
	if _, err := io.ReadFull(d, header[:]); err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(header[:8]) != binary.LittleEndian.Uint32(header[8:]) {
		return nil, errors.New("plan recording header checksum mismatch")
	}
	size := binary.LittleEndian.Uint32(header[:4])
	if size > rawFrameLimit {
		return nil, errFrameLimit
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(d, data); err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(data) != binary.LittleEndian.Uint32(header[4:8]) {
		return nil, errors.New("plan recording frame checksum mismatch")
	}
	return data, nil
}
