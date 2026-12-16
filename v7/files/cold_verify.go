package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"

	"mycelium/v7/contract"
)

func verifyColdFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef, direct bool) error {
	f, buf, release, err := openColdRead(root, path, direct)
	if err != nil {
		return err
	}
	defer f.Close()
	defer release()
	_, err = verifyBlobFile(ctx, f, ref, buf)
	return err
}

func verifyBlobFile(ctx context.Context, f *os.File, ref contract.FileRef, buf []byte) (os.FileInfo, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return info, ErrIntegrity
	}
	h := sha256.New()
	n, err := io.CopyBuffer(h, contextReader{ctx, f}, buf)
	if err != nil {
		return nil, err
	}
	if n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return info, ErrIntegrity
	}
	return info, nil
}
