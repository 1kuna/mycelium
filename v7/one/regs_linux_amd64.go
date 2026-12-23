package one

import "syscall"

const (
	nrAffinity, nrExecve, nrExecveat, nrExitGroup = 204, 59, 322, 231
	elfMachine                                    = 62
)

// syscall; then, should an exec fail: exit(126)
var standInCode = []byte("\x0f\x05" + "\xbf\x7e\x00\x00\x00" + "\xb8\xe7\x00\x00\x00" + "\x0f\x05")

type regs struct{ r syscall.PtraceRegs }

func getregs(tid int) (r regs, err error) { err = syscall.PtraceGetRegs(tid, &r.r); return }
func (r *regs) set(tid int) error         { return syscall.PtraceSetRegs(tid, &r.r) }
func (r *regs) nr() uint64                { return r.r.Orig_rax }
func (r *regs) sp() uint64                { return r.r.Rsp }
func (r *regs) arg(i int) uint64          { return *r.at(i) }
func (r *regs) setArg(i int, v uint64)    { *r.at(i) = v }
func (r *regs) at(i int) *uint64          { return []*uint64{&r.r.Rdi, &r.r.Rsi, &r.r.Rdx}[i] }

func (r *regs) pc() uint64 { return r.r.Rip }

func (r *regs) call(at, nr, a, b, c uint64) {
	r.r.Rax, r.r.Orig_rax, r.r.Rdi, r.r.Rsi, r.r.Rdx = nr, ^uint64(0), a, b, c
	r.r.Rip = at
}

// answer gives the system call this result instead of making it.
func (r *regs) answer(tid int, v uint64) {
	r.r.Orig_rax, r.r.Rax = ^uint64(0), v
	_ = r.set(tid)
}
