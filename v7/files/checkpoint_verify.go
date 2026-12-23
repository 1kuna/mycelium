package files

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// VerifyCheckpoint checks the bytes that a subsequent staging request
// will see. If a corrupt queue copy shadows an intact copy, replace it
// with the verified bytes before reporting success.
func (s *Store) VerifyCheckpoint(ctx context.Context, ref contract.FileRef) (bool, error) {
	if !validRef(ref) {
		return false, ErrIntegrity
	}
	if s.expired != nil {
		if gone, err := s.expired(ctx, ref.SHA256); gone || err != nil {
			return false, err
		}
	}
	f, _, gone, err := s.openLocal(ref.SHA256, -1)
	if gone || err != nil {
		return false, err
	}
	if f != nil {
		_, err = verifyBlobFile(ctx, f, ref, nil, nil, nil)
		f.Close()
		if !errors.Is(err, ErrIntegrity) {
			return err == nil, err
		}
	}
	corrupt := f != nil
	var coldErr error
	if s.cold != nil {
		cold, info, gone, err := s.cold.find(ref.SHA256, ref.SizeBytes)
		if gone {
			return false, err
		}
		coldErr = err
		if cold != nil {
			defer cold.Close()
			source := &failingReader{Reader: cold}
			if corrupt {
				coldErr = s.repairCheckpoint(ctx, ref, source)
			} else {
				_, coldErr = verifyBlobFile(ctx, cold, ref, nil, nil, nil)
				source.err = coldErr
			}
			if coldErr == nil {
				return true, nil
			}
			if errors.Is(coldErr, ErrIntegrity) || source.err != nil && ctx.Err() == nil {
				s.cold.copies.distrust(blobFile(ref), info)
			}
			corrupt = corrupt || errors.Is(coldErr, ErrIntegrity)
		}
	}
	for _, holder := range s.index.Holders(ref.SHA256, "") {
		err := s.verifyPeerCheckpoint(ctx, ref, holder, corrupt)
		if err == nil {
			return true, nil
		}
		corrupt = corrupt || errors.Is(err, ErrIntegrity)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if corrupt {
		return false, &contract.APIError{Status: http.StatusConflict, Code: contract.CodeCheckpointIntegrityFailed,
			Message: "checkpoint " + ref.SHA256 + " failed SHA-256 verification; restore a verified copy before resuming"}
	}
	if present, _ := s.index.elsewhere(ref.SHA256, ref.SizeBytes); present && coldErr == nil {
		return false, unavailable()
	}
	return false, coldErr
}

// failingReader keeps a read error apart from those of what is done with
// the bytes.
type failingReader struct {
	io.Reader
	err error
}

func (r *failingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

func (s *Store) verifyPeerCheckpoint(ctx context.Context, ref contract.FileRef, holder contract.FileHolder, repair bool) error {
	transport := contract.PinnedTransport(holder.Pin)
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, holder.URL+blobsPath+ref.SHA256, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+cmp.Or(holder.Key, s.peerToken))
	res, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return unavailable()
	}
	if repair {
		return s.repairCheckpoint(ctx, ref, res.Body)
	}
	h := sha256.New()
	limit := &io.LimitedReader{R: res.Body, N: ref.SizeBytes}
	n, err := io.Copy(h, limit)
	if err != nil {
		return err
	}
	var extra [1]byte
	_, err = io.ReadFull(res.Body, extra[:])
	if n != ref.SizeBytes || err == nil || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return ErrIntegrity
	}
	if err != io.EOF {
		return err
	}
	return nil
}

func (s *Store) repairCheckpoint(ctx context.Context, ref contract.FileRef, source io.Reader) error {
	release, err := s.reserve(uint64(ref.SizeBytes), "checkpoint repair")
	if err != nil {
		return err
	}
	defer release()
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := copyVerifiedFile(contextReader{ctx, source}, tmp, ref); err != nil {
		return err
	}
	unlock, err := s.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	defer unlock()
	if s.expired != nil {
		if gone, err := s.expired(ctx, ref.SHA256); err != nil {
			return err
		} else if gone {
			return unavailable()
		}
	}
	return s.placeLocked(ref, tmp, true)
}
