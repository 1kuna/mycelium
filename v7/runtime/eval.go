//go:build darwin || linux

package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func evalPath(root string) string { return filepath.Join(root, ".myce-eval.json") }

// Keep the launcher's private status line bounded even with many inputs.
type evalWindow struct {
	ExecUS  int64 `json:"exec_us,omitempty"`
	ReadyUS int64 `json:"ready_us,omitempty"`
}

type evalProof struct {
	evalWindow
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
	evalWindow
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
	r.evalWindow = proof.evalWindow
	r.Leader = os.Getpid()
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return writeFileAtomic(evalPath(p.Dirs.Root), data)
}

// A frozen eval may ask its confined launcher to rendezvous with the
// operator after verification and before exec. Only a loopback port is
// accepted. No worker state crosses the socket. Termination still wins.
func (p *plan) evalBarrier(eof, terms <-chan struct{}) error {
	args := p.main().Argv
	port, requested := strings.CutPrefix(args[len(args)-1], "--myce-eval-barrier=")
	if !requested {
		return nil
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || !p.Policy.Network {
		return errors.New("invalid eval barrier")
	}
	conn, err := net.DialTimeout("tcp4", "127.0.0.1:"+port, time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(p.Members[0].ReadyTimeout)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte("G")); err != nil {
		return err
	}
	released := make(chan bool, 1)
	go func() {
		var b [1]byte
		_, err := io.ReadFull(conn, b[:])
		released <- err == nil && b[0] == '1'
	}()
	select {
	case ok := <-released:
		if ok {
			return nil
		}
	case <-terms:
	case <-eof:
	}
	return errors.New("eval barrier interrupted")
}
