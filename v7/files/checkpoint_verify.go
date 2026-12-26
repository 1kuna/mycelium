package files

import (
	"context"
	"errors"
	"io"
	"net/http"

	"mycelium/v7/contract"
)

var errCheckpointExpired = errors.New("checkpoint expired during repair")

// VerifyCheckpoint checks the bytes that a subsequent staging request
// will see. If a corrupt queue copy shadows an intact copy, replace it
// with the verified bytes before reporting success.
func (s *Store) VerifyCheckpoint(ctx context.Context, ref contract.FileRef) (bool, error) {
	if !validRef(ref) {
		return false, ErrIntegrity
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
		cold, info, err := s.cold.find(ref.SHA256, ref.SizeBytes)
		coldErr = err
		if cold != nil {
			defer cold.Close()
			source := &failingReader{Reader: cold}
			if corrupt {
				coldErr = s.putVerified(ctx, source, ref, repairBlob)
				if coldErr == errCheckpointExpired {
					return false, nil
				}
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
		if err == errCheckpointExpired {
			return false, nil
		}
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
	req, err := s.holderRequest(ctx, holder, http.MethodGet, ref.SHA256)
	if err != nil {
		return err
	}
	res, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return unavailable()
	}
	if repair {
		return s.putVerified(ctx, res.Body, ref, repairBlob)
	}
	return writeVerified(res.Body, nil, ref)
}
