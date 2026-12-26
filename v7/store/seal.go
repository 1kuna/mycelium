package store

import (
	"bytes"
	"crypto/aes"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"golang.org/x/crypto/xts"
)

// Seal encrypts a queue's database page by page, so that a copy on another
// machine says nothing to who finds it (#1176): no row, no index, no freed
// page. SQLite works on such a file through the VFS in sealed.go. A page is the
// same bytes in the database, in SQLite's WAL and in the log that the members
// share, so what a commit wrote is sent as it is.
//
// XTS is what disk encryption uses. It keeps a page's size and ties the page to
// its number. It doesn't show that someone changed a page: the checksums of the
// rows and of the pages are for that.
type Seal struct {
	key   string // as in its file
	id    [sealID]byte
	xts   *xts.Cipher
	vfs   string
	files map[sealedKind]uintptr // SQLite's methods for them, under sealsMu
}

const (
	sealedPage = 4096 // the only page size of a sealed database
	sealID     = 12
	// Instead of SQLite's own 16 bytes, a sealed file begins with this and the
	// ID of its key. 16 bytes follow as they are: the size of a page, format
	// versions, the count of changes and the count of pages.
	sealMagic = "myq1"
	pageHead  = 32
	sqliteIs  = "SQLite format 3\x00"
)

// ErrSealed means that this process wasn't given the key (NewSeal).
var ErrSealed = errors.New("store: this copy of the queue is encrypted, and its key isn't here")

var (
	sealsMu sync.Mutex
	seals   = map[string]*Seal{} // by ID
)

// NewSealKey makes a key, as text for a file.
func NewSealKey() string {
	key := make([]byte, 32)
	rand.Read(key)
	return hex.EncodeToString(key)
}

// NewSeal uses a key's text. From then on this process can open the databases
// that have it.
func NewSeal(key string) (*Seal, error) {
	key = strings.TrimSpace(key)
	raw, err := hex.DecodeString(key)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("store: the queue's key is unreadable")
	}
	s := &Seal{key: key, files: map[sealedKind]uintptr{}}
	id := sha256.Sum256([]byte("mycelium queue key " + key))
	copy(s.id[:], id[:])
	sealsMu.Lock()
	defer sealsMu.Unlock()
	if was := seals[s.ID()]; was != nil {
		return was, nil
	}
	pages, err := hkdf.Key(sha256.New, raw, nil, "mycelium queue pages 1", 64)
	if err != nil {
		return nil, err
	}
	if s.xts, err = xts.NewCipher(aes.NewCipher, pages); err != nil {
		return nil, err
	}
	if err := s.register(); err != nil {
		return nil, err
	}
	seals[s.ID()] = s
	return s, nil
}

// Key is the key's text.
func (s *Seal) Key() string { return s.key }

// ID tells keys apart and gives nothing of the key away.
func (s *Seal) ID() string { return hex.EncodeToString(s.id[:]) }

// seal encrypts page no in place.
func (s *Seal) seal(no uint32, page []byte) {
	if no == 1 {
		copy(page, sealMagic)
		copy(page[len(sealMagic):], s.id[:])
		page = page[pageHead:]
	}
	s.xts.Encrypt(page, page, uint64(no))
}

// open decrypts page no in place. One that was never written stays empty.
func (s *Seal) open(no uint32, page []byte) {
	if no == 1 {
		copy(page, sqliteIs)
		page = page[pageHead:]
	} else if binary.LittleEndian.Uint64(page) == 0 && bytes.Count(page, []byte{0}) == len(page) {
		return
	}
	s.xts.Decrypt(page, page, uint64(no))
}

// KeyID says which key the closed database in file needs, or "" for a plain one.
// If this process had it open, closing it here would end SQLite's locks on it:
// https://www.sqlite.org/howtocorrupt.html#_posix_advisory_locks_canceled_by_a_separate_thread_doing_close_
func KeyID(file string) (string, error) {
	f, err := os.Open(file)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil // it is yet to be made
	} else if err != nil {
		return "", err
	}
	defer f.Close()
	return keyID(f)
}

func keyID(f io.ReaderAt) (string, error) {
	head := make([]byte, len(sealMagic)+sealID)
	if _, err := f.ReadAt(head, 0); err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	if id, ok := bytes.CutPrefix(head, []byte(sealMagic)); ok {
		return hex.EncodeToString(id), nil
	}
	return "", nil
}

func sealWith(id string) (*Seal, error) {
	sealsMu.Lock()
	defer sealsMu.Unlock()
	s := seals[id]
	if s == nil && id != "" {
		return nil, fmt.Errorf("%w (ID %s)", ErrSealed, id)
	}
	return s, nil
}

// sealOf is the key of the closed database in file, or nil for a plain one.
func sealOf(file string) (*Seal, error) {
	id, err := KeyID(file)
	if err != nil {
		return nil, err
	}
	return sealWith(id)
}

// plainFile reads a database as if it were never sealed.
type plainFile struct {
	io.Closer
	in   io.Reader
	seal *Seal
	no   uint32
	page []byte
	rest []byte
}

// OpenPlain reads the closed database in file, decrypted if it is sealed.
func OpenPlain(file string) (io.ReadCloser, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	id, err := keyID(f)
	var seal *Seal
	if err == nil {
		seal, err = sealWith(id)
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if seal == nil {
		return f, nil
	}
	return &plainFile{Closer: f, in: f, seal: seal, page: make([]byte, sealedPage)}, nil
}

func (p *plainFile) Read(b []byte) (int, error) {
	if len(p.rest) == 0 {
		if _, err := io.ReadFull(p.in, p.page); err != nil {
			return 0, err
		}
		p.no++
		p.seal.open(p.no, p.page)
		p.rest = p.page
	}
	n := copy(b, p.rest)
	p.rest = p.rest[n:]
	return n, nil
}

// sealTo writes the plain database that in gives.
func (s *Seal) sealTo(out io.Writer, in io.Reader) error {
	page := make([]byte, sealedPage)
	for no := uint32(1); ; no++ {
		if _, err := io.ReadFull(in, page); errors.Is(err, io.EOF) && no > 1 {
			return nil
		} else if err != nil {
			return err
		}
		// https://www.sqlite.org/fileformat2.html#page_size
		if no == 1 && (string(page[:len(sqliteIs)]) != sqliteIs || binary.BigEndian.Uint16(page[16:]) != sealedPage) {
			return fmt.Errorf("store: only a database with pages of %d bytes can be encrypted", sealedPage)
		}
		s.seal(no, page)
		if _, err := out.Write(page); err != nil {
			return err
		}
	}
}
