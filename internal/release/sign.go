package release

import (
	"debug/elf"
	"debug/macho"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"mycelium/internal/myce"
)

// WriteManifest verifies and signs artifacts on the publisher.
func WriteManifest(dir, version, key, commit, receipt, receiptHash string) error {
	m := myce.ReleaseManifest{Version: version, StartGate: myce.StartGateProtocol, AttemptProtocol: myce.AttemptProtocol}
	if receipt != "" || receiptHash != "" || commit != "" {
		var err error
		m, err = verifiedAssembly(dir, version, commit, receipt, receiptHash)
		if err != nil {
			return err
		}
	} else {
		for _, target := range myce.ReleaseTargets {
			a := myce.ReleaseArtifact{OS: target.OS, Arch: target.Arch, File: "myce-" + target.OS + "-" + target.Arch}
			path := filepath.Join(dir, a.File)
			st, err := os.Lstat(path)
			if err != nil {
				return err
			}
			if !st.Mode().IsRegular() {
				return errors.New("release artifact must be a regular executable")
			}
			a.Size = st.Size()
			if a.OS == "linux" {
				bin, err := elf.Open(path)
				if err != nil {
					return errors.New("release artifact is not Linux ELF")
				}
				machine := elf.EM_X86_64
				if a.Arch == "arm64" {
					machine = elf.EM_AARCH64
				}
				valid := bin.Machine == machine
				bin.Close()
				if !valid {
					return errors.New("wrong Linux release architecture")
				}
			} else {
				bin, err := macho.Open(path)
				if err != nil {
					return errors.New("release artifact is not native macOS Mach-O")
				}
				valid := bin.Cpu == macho.CpuArm64
				bin.Close()
				if !valid {
					return errors.New("wrong macOS release architecture")
				}
				out, err := exec.Command(path, "version", "--json").Output()
				if err != nil {
					return errors.New("Mac release must be built and inspected natively on macOS arm64")
				}
				var info myce.VersionInfo
				if json.Unmarshal(out, &info) != nil || info.Version != version || info.StartGate != m.StartGate || info.AttemptProtocol != m.AttemptProtocol || !info.NativeSensing {
					return errors.New("Mac release lacks the expected protocol or native sensing")
				}
				a.NativeSensing = true
			}
			a.SHA256, err = myce.FileSHA256(path)
			if err != nil {
				return err
			}
			m.Artifacts = append(m.Artifacts, a)
		}
	}
	data, err := myce.SignRelease(m, key)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "release.json"), data, 0644); err != nil {
		return err
	}
	var checksums strings.Builder
	for _, a := range m.Artifacts {
		fmt.Fprintf(&checksums, "%s  %s\n", a.SHA256, a.File)
	}
	return os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(checksums.String()), 0644)
}
