package one

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	nrAffinity, nrExecve, nrExecveat, nrExitGroup = 123, 221, 281, 94
	elfMachine                                    = 183
)

// svc; then, should an exec fail: exit(126)
var standInCode = []byte("\x01\x00\x00\xd4" + "\xc0\x0f\x80\xd2" + "\xc8\x0b\x80\xd2" + "\x01\x00\x00\xd4")

type regs struct{ r unix.PtraceRegsArm64 }

func getregs(tid int) (r regs, err error) { err = unix.PtraceGetRegSetArm64(tid, 1, &r.r); return }
func (r *regs) set(tid int) error         { return unix.PtraceSetRegSetArm64(tid, 1, &r.r) }
func (r *regs) nr() uint64                { return r.r.Regs[8] }
func (r *regs) arg(i int) uint64          { return r.r.Regs[i] }
func (r *regs) setArg(i int, v uint64)    { r.r.Regs[i] = v }
func (r *regs) sp() uint64                { return r.r.Sp }

func (r *regs) pc() uint64 { return r.r.Pc }

func (r *regs) call(at, nr, a, b, c uint64) {
	r.r.Regs[8], r.r.Regs[0], r.r.Regs[1], r.r.Regs[2] = nr, a, b, c
	r.r.Pc = at
}

// answer gives the system call this result instead of making it.
func (r *regs) answer(tid int, v uint64) {
	no := int32(-1)
	iov := unix.Iovec{Base: (*byte)(unsafe.Pointer(&no)), Len: 4}
	_, _, _ = syscall.Syscall6(syscall.SYS_PTRACE, unix.PTRACE_SETREGSET, uintptr(tid), 0x404, uintptr(unsafe.Pointer(&iov)), 0, 0)
	r.r.Regs[0] = v
	_ = r.set(tid)
}
