package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"

	"mycelium/v7/contract"
)

func verifyColdFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef, direct bool, budget *NASCopyBudget, t *turn) error {
	f, buf, release, err := openColdRead(root, path, direct)
	if err != nil {
		return err
	}
	defer f.Close()
	defer release()
	_, err = verifyBlobFile(ctx, f, ref, buf, budget, t)
	return err
}

// verifyBlobFile reads f whole, in t's turns when it is background work.
func verifyBlobFile(ctx context.Context, f *os.File, ref contract.FileRef, buf []byte, budget *NASCopyBudget, t *turn) (os.FileInfo, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return info, ErrIntegrity
	}
	h := sha256.New()
	var bytes io.Reader = f
	var sink io.Writer = h
	if t != nil {
		bytes, sink = t.reader(f), t.writer(h)
	}
	source := budget.reader(ctx, bytes)
	if len(buf) != 0 && budget != nil {
		// Direct I/O requires aligned reads. Charge at least one block
		// even if the ordinary copy chunk is smaller.
		const alignment = 4096
		buf = buf[:min(len(buf), max(alignment, budget.chunk/alignment*alignment))]
		source = alignedHashReader{contextReader{ctx, bytes}, budget}
	}
	n, err := io.CopyBuffer(sink, source, buf)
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
