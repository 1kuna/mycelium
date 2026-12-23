package one

import (
	"io"

	"github.com/klauspost/compress/zstd"

	"mycelium/v7/body"
)

// AttachMsg opens each of a home's two connections to a guest.
type AttachMsg struct {
	Run        string // the same on both
	Job, Files bool   // a guest that belongs to one job (package follow)
	Bulk       bool   // file contents and results; the other carries work and signs of life
}

type Hello struct{ Places int }

type Welcome struct {
	Name   string // home's identity
	UID    int
	GID    int
	Groups []int
	Uname  [3]string
}

type Task struct {
	ID    int64
	Child body.Child
	Dirs  map[string]*body.Listing // folders that changed since this computer last heard
	Seqs  map[string]int64         // the version of each folder it must see
}

type Result struct {
	Task    int64
	Ending  body.Ending
	Out     []body.Out
	Reads   []body.Read
	Opened  []string
	Writes  []body.Write
	Moved   int64
	SetupNS int64
	SaveNS  int64
}

// Applied says what the files a child wrote are called at home now, so the
// computer that made them need not be sent them.
type Applied struct{ Sigs map[string]string }

// Hot is what earlier children needed, so a new computer can have it before
// being asked for work.
type Hot struct {
	Dirs  map[string]*body.Listing
	Files []string
}

type FetchMsg struct {
	Path string
	Off  int64
}

// squeezed compresses each message on its own: tools and objects shrink two
// to four times, which matters over wireless.
type squeezed struct {
	io.Closer
	r *zstd.Decoder
	w *zstd.Encoder
}

func squeeze(c io.ReadWriteCloser) (*squeezed, error) {
	w, err := zstd.NewWriter(c, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20))
	if err != nil {
		return nil, err
	}
	r, err := zstd.NewReader(c, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(1<<20))
	return &squeezed{c, r, w}, err
}

func (s *squeezed) Read(b []byte) (int, error) { return s.r.Read(b) }
func (s *squeezed) Write(b []byte) (int, error) {
	if _, err := s.w.Write(b); err != nil {
		return 0, err
	}
	return len(b), s.w.Flush()
}
