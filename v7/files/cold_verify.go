package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"

	"mycelium/v7/contract"
)

func verifyColdFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef, direct bool, budget *NASCopyBudget) error {
	f, buf, release, err := openColdRead(root, path, direct)
	if err != nil {
		return err
	}
	defer f.Close()
	defer release()
	_, err = verifyBlobFile(ctx, f, ref, buf, budget)
	return err
}

func verifyBlobFile(ctx context.Context, f *os.File, ref contract.FileRef, buf []byte, budget *NASCopyBudget) (os.FileInfo, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return info, ErrIntegrity
	}
	var source io.Reader = budget.reader(ctx, f)
	if len(buf) != 0 && budget != nil {
		// Direct I/O requires aligned reads. Charge at least one block
		// even if the ordinary copy chunk is smaller.
		const alignment = 4096
		buf = buf[:min(len(buf), max(alignment, budget.chunk/alignment*alignment))]
		source = alignedHashReader{contextReader{ctx, f}, budget}
	}
	h := sha256.New()
	n, err := io.CopyBuffer(h, source, buf)
	if err != nil {
		return nil, err
	}
	if n != ref.SizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return info, ErrIntegrity
	}
	return info, nil
}

type alignedHashReader struct {
	contextReader
	budget *NASCopyBudget
}

func (r alignedHashReader) Read(p []byte) (int, error) {
	if err := r.budget.permit(r.ctx, len(p)); err != nil {
		return 0, err
	}
	return r.contextReader.Read(p)
}
