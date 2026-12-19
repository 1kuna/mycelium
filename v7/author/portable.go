package author

import (
	"archive/tar"
	"debug/elf"
	"debug/macho"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
)

// Use the same resource grammar and placement rules as a project entry.
func (cmd PortableOptions) applyNeeds(e *entry) error {
	if cmd.Needs != "" {
		type requirements struct {
			Needs needs      `yaml:",inline"`
			Disk  *diskNeeds `yaml:"disk"`
		}
		var resources *requirements
		if err := strict([]byte(cmd.Needs), &resources); err != nil {
			return fmt.Errorf("--needs: %w", err)
		}
		if resources == nil {
			return errors.New("--needs requires a resource map")
		}
		e.Needs, e.Disk = resources.Needs, resources.Disk
	}
	n := &e.Needs
	if cmd.CPU != 0 {
		if n.CPUCores != 0 && n.CPUCores != cmd.CPU {
			return errors.New("--cpu conflicts with needs.cpu_cores")
		}
		n.CPUCores = cmd.CPU
	}
	if cmd.GPU != "" {
		if !n.Platform.zero() {
			return errors.New("choose either --gpu or needs.platform")
		}
		n.Platform.Required = []string{cmd.GPU}
	}
	if n.GPU != nil && len(n.GPU.Devices) != 0 {
		return errors.New("declare supported platforms and memory, or use an adapter for a reasoned device pin")
	}
	tool := cmd.Command[0]
	if e.Environment.LockFile == "" && !strings.ContainsAny(tool, "/\\") && !slices.Contains(n.Tools, tool) {
		n.Tools = append(n.Tools, tool)
	}
	return nil
}

// Inspect the exact archive the worker will receive. Git export rules can
// omit a file that exists in the checkout. Never run it to learn its ABI.
func inspectCommand(s *spec, archive string) error {
	cmd := s.Run.Command
	name := cmd[0]
	direct := strings.ContainsAny(name, "/\\")
	if !direct {
		switch name {
		case "python", "python3", "sh", "bash":
			if len(cmd) < 2 || strings.HasPrefix(cmd[1], "-") {
				return nil
			}
			name = cmd[1]
		default:
			return nil
		}
	}
	name = path.Clean(strings.ReplaceAll(name, "\\", "/"))
	if !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, ":\x00") {
		return errors.New("use a path inside the project or stage the file with --input")
	}
	if !direct {
		if _, ok := s.Inputs[name]; ok {
			return nil
		}
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return fmt.Errorf("%s missing from frozen source, commit it or check Git export rules", name)
		}
		if err != nil {
			return err
		}
		if h.Name != name {
			continue
		}
		if !direct {
			return nil
		}
		if h.Typeflag != tar.TypeReg || h.Mode&0111 == 0 {
			return fmt.Errorf("%s must be a committed executable file, or invoke its interpreter directly", name)
		}
		return executableTarget(s, tr)
	}
}

// A header establishes a necessary machine kind, never proof of the
// runtime libraries, accelerator support or production parity.
func executableTarget(s *spec, r io.Reader) error {
	var header [64]byte
	n, err := io.ReadFull(r, header[:])
	if n >= 2 && string(header[:2]) == "#!" {
		return nil
	}
	unsupported := errors.New("unrecognized executable format or architecture, use an interpreter or declare native variants in an adapter")
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	var t target
	var linux elf.Header64
	var mac macho.FileHeader
	switch {
	case string(header[:4]) == elf.ELFMAG:
		if _, err := binary.Decode(header[:n], binary.LittleEndian, &linux); err != nil {
			return unsupported
		}
		// 64-bit little endian, System V or Linux ABI.
		abi := elf.OSABI(header[elf.EI_OSABI])
		kind := elf.Type(linux.Type)
		if elf.Class(header[elf.EI_CLASS]) != elf.ELFCLASS64 || elf.Data(header[elf.EI_DATA]) != elf.ELFDATA2LSB ||
			(abi != elf.ELFOSABI_NONE && abi != elf.ELFOSABI_LINUX) || (kind != elf.ET_EXEC && kind != elf.ET_DYN) {
			return unsupported
		}
		t.OS = "linux"
		switch elf.Machine(linux.Machine) {
		case elf.EM_X86_64:
			t.Arch = "amd64"
		case elf.EM_AARCH64:
			t.Arch = "arm64"
		default:
			return unsupported
		}
	case binary.LittleEndian.Uint32(header[:]) == macho.Magic64:
		if _, err := binary.Decode(header[:n], binary.LittleEndian, &mac); err != nil || mac.Type != macho.TypeExec {
			return unsupported
		}
		t.OS = "darwin"
		switch mac.Cpu {
		case macho.CpuAmd64:
			t.Arch = "amd64"
		case macho.CpuArm64:
			t.Arch = "arm64"
		default:
			return unsupported
		}
	default:
		return unsupported
	}
	s.Targets = []target{t}
	return nil
}
