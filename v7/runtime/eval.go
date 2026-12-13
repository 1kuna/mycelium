//go:build darwin || linux

package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

func evalPath(root string) string { return filepath.Join(root, ".myce-eval.json") }

// Keep the launcher's private status line bounded even with many inputs.
type evalProof struct {
	Binary string   `json:"binary"`
	Digest [32]byte `json:"digest"`
}

// The confined launcher hashes the direct executable and every staged input
// before starting the first member. An unreadable or changed file leaves an
// ordinary eval without evidence. No interpreter or PATH lookup is attested.
func (p *plan) verifyEval(cmd *exec.Cmd) *evalProof {
	if cmd.Dir != p.Dirs.Work || cmd.Path != cmd.Args[0] || !filepath.IsLocal(cmd.Path) ||
		!strings.Contains(cmd.Path, "/") || filepath.Clean(cmd.Path) != cmd.Path {
		return nil
	}
	root, err := os.OpenRoot(cmd.Dir)
	if err != nil {
		return nil
	}
	defer root.Close()
	hash := func(name string) contract.FileRef {
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			return contract.FileRef{}
		}
		f, err := root.Open(name)
		if err != nil {
			return contract.FileRef{}
		}
		defer f.Close()
		if name == cmd.Path {
			var prefix [2]byte
			if _, err := f.ReadAt(prefix[:], 0); err != nil || string(prefix[:]) == "#!" {
				return contract.FileRef{}
			}
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		if err != nil || n != info.Size() {
			return contract.FileRef{}
		}
		return contract.FileRef{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: info.Size()}
	}
	for name, expected := range p.Eval.Files {
		if hash(name) != expected {
			return nil
		}
	}
	binary := hash(cmd.Path).SHA256
	if binary == "" {
		return nil
	}
	receipt := p.evalReceipt(cmd.Args, binary)
	return &evalProof{Binary: binary, Digest: receipt.digest()}
}

type evalReceipt struct {
	*contract.EvalInputs
	Ref                contract.AttemptRef `json:"ref"`
	Leader             int                 `json:"leader"`
	Binary             string              `json:"binary"`
	Argv               []string            `json:"argv"`
	Port               int                 `json:"port"`
	Cores              float64             `json:"cores"`
	Devices            []string            `json:"devices"`
	DeviceFingerprints []string            `json:"device_fingerprints"`
}

func (p *plan) evalReceipt(argv []string, binary string) evalReceipt {
	r := evalReceipt{EvalInputs: p.Eval, Ref: p.Ref, Binary: binary,
		Argv: argv, Port: p.Policy.Ports[0], Cores: p.Cores}
	for _, device := range p.Devices {
		r.Devices = append(r.Devices, device.ID)
		r.DeviceFingerprints = append(r.DeviceFingerprints, device.Fingerprint)
	}
	return r
}

func (r evalReceipt) digest() [32]byte {
	data, _ := json.Marshal(r)
	return sha256.Sum256(data)
}

// Only publish after readiness and successful exec of main. The supervisor
// checks its plan against the launcher's digest of the actual exec arguments
// and verified files, then binds the receipt to its own custody outside work.
func (p *plan) recordEval(proof *evalProof) error {
	r := p.evalReceipt(p.Members[0].Argv, proof.Binary)
	if r.digest() != proof.Digest {
		return errors.New("eval launch differs from supervisor plan")
	}
	r.Leader = os.Getpid()
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return writeFileAtomic(evalPath(p.Dirs.Root), data)
}
