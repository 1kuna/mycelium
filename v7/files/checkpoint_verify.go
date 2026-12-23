package files

import (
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
		cold, _, gone, err := s.cold.find(ref.SHA256, ref.SizeBytes)
		if gone {
			return false, err
		}
		coldErr = err
		if cold != nil {
			defer cold.Close()
			if corrupt {
				coldErr = s.repairCheckpoint(ctx, ref, cold)
			} else {
				_, coldErr = verifyBlobFile(ctx, cold, ref, nil, nil, nil)
			}
			if coldErr == nil {
				return true, nil
			}
			corrupt = corrupt || errors.Is(coldErr, ErrIntegrity)
		}
	}
	if s.peerToken != "" {
		for _, holder := range s.index.Holders(ref.SHA256, "") {
			err := s.verifyPeerCheckpoint(ctx, ref, holder.URL, holder.Pin, corrupt)
			if err == nil {
				return true, nil
			}
			corrupt = corrupt || errors.Is(err, ErrIntegrity)
		}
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

func (s *Store) verifyPeerCheckpoint(ctx context.Context, ref contract.FileRef, url, pin string, repair bool) error {
	transport := contract.PinnedTransport(pin)
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+blobsPath+ref.SHA256, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.peerToken)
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
