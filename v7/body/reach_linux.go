package body

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// A guest never gives a result that the machine itself wouldn't. So it notices
// whenever its job reaches for something a guest doesn't have, and the job is
// started over on the machine. That is safe, because nothing it did left the guest.
//
// Files are noticed in three ways: a look at what home keeps to itself
// (View.meets), a change outside the job's own folders (outside), and an answer
// that has changed at home since it was given (View.stale). The network is a
// stand-in whose every packet counts (wire), and the kernel's audit tells of the
// rest: sockets without a file, other processes, and memory shared by a number.

// Reach ends a job that needs more than a guest has.
func (v *View) Reach(why string) {
	v.mu.Lock()
	v.closed = v.closed || v.why == ""
	v.mu.Unlock()
	v.Distrust(why)
}

// --- files ---

// freezers matches what CRIU itself makes for a moment while it freezes or wakes
// a job. Each name is in its source.
var freezers = regexp.MustCompile(`/link_remap\.[^/]*$|^/run/criu\.kdat(\.tmp)?$|^/(tmp/)?(\.criu\.(move_mount_set_group|mntns|cgmounts|cgyard)|cr-tmpfs|crtools-put-root)\.[^/]{6}$`)

// outside is the first change in up, the job's own layer, that isn't below one
// of the folders in own. Folders on the way there are copied whenever something
// is made in them, which alone changes nothing.
func (v *View) outside(up string, own []string) (string, error) {
	found := errors.New("found")
	at := ""
	err := filepath.WalkDir(up, func(p string, e os.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil // it is gone again
		}
		if err != nil {
			return err
		}
		q := "/" + strings.TrimPrefix(strings.TrimPrefix(p, up), "/")
		if slices.ContainsFunc(own, func(o string) bool { return Under(q, o) }) {
			if e.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if e.IsDir() && Aside(q) {
			return filepath.SkipDir
		}
		if e.IsDir() {
			if q == "/" || slices.ContainsFunc(own, func(o string) bool { return Under(o, q) }) {
				return nil
			}
			was := v.list(filepath.Dir(q)).Ents[filepath.Base(q)]
			if now := Lstat(p); now == nil || was != nil && was.Mode == now.Mode && was.UID == now.UID && was.GID == now.GID {
				return nil
			}
		}
		if freezers.MatchString(q) {
			if e.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		at = q
		return found
	})
	if err != nil && err != found {
		return "", err
	}
	return at, nil
}

// recordChange records what a single scan found and reports whether it found anything.
func (v *View) recordChange(path string, err error) bool {
	switch {
	case err != nil:
		v.Distrust("guest: what it changed: " + err.Error())
	case path != "":
		v.Reach("it changes " + path + ", which is not in its own folders")
	default:
		return false
	}
	return true
}

// changes watches for one while the job runs. Another program may be waiting for it.
func (v *View) changes(up string, own []string, over chan struct{}) {
	for {
		if v.recordChange(v.outside(up, own)) {
			return
		}
		select {
		case <-over:
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
}

// asks notes that the job was told about name in l, or with "" about all of it.
func (v *View) asks(l *Listing, name string) {
	if l.Still {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if l.Asked == nil {
		l.Asked = map[string]bool{}
	}
	l.Asked[name] = true
}

// stale is something the job was told that is no longer so at home, "" when
// there is nothing or home can't be asked: without home, the job couldn't have
// learned of it either.
func (v *View) stale() string {
	type ask struct {
		dir string
		l   *Listing
		of  []string
	}
	var asks []ask
	v.mu.Lock()
	for d, l := range v.dirs {
		if len(l.Asked) != 0 {
			a := ask{dir: d, l: l}
			for n := range l.Asked {
				a.of = append(a.of, n)
			}
			asks = append(asks, a)
		}
	}
	v.mu.Unlock()
	is := func(l *Listing, n string) string {
		if slices.Contains(l.Closed, n) {
			return "closed"
		}
		return l.Ents[n].Sig()
	}
	for _, a := range asks {
		now, err := v.home.Again(a.dir)
		if err != nil || now.Broken() != "" {
			continue
		}
		apart(a.dir, now)
		if slices.Contains(a.of, "") {
			for n := range now.Ents {
				a.of = append(a.of, n)
			}
			for n := range a.l.Ents {
				a.of = append(a.of, n)
			}
		}
		for _, n := range a.of {
			p := filepath.Join(a.dir, n)
			if n == "" || is(a.l, n) == is(now, n) {
				continue
			}
			// A job that was put away and woke has its own folders here. The ones it
			// had on its machine are gone, or only stood in for.
			if !slices.ContainsFunc(v.own, func(o string) bool { return Under(o, p) }) {
				return p
			}
		}
	}
	return ""
}

func (v *View) follows(over chan struct{}) {
	for {
		select {
		case <-over:
			return
		case <-time.After(5 * time.Second):
		}
		if v.staleNow() {
			return
		}
	}
}

func (v *View) staleNow() bool {
	p := v.stale()
	if p != "" {
		v.Reach("it looks at " + p + ", which changed while it ran")
	}
	return p != ""
}

// --- the network ---

// wire stands in for the network. The job finds a card with an address and a way
// out, and whatever it sends there is seen here. On its own machine others may
// also listen, so each port that refused it is seen too. looks tells of what it
// opens below /proc, where some files are about what others do.
type wire struct {
	mu       sync.Mutex
	card, lo int
	looks    int
	freezers map[int]bool // which look there too
	asked    map[string]time.Time
}

func plug(alone bool, proc string) (w *wire, err error) {
	w = &wire{card: -1, lo: -1, looks: -1, asked: map[string]time.Time{}, freezers: map[int]bool{}}
	loUp()
	if alone {
		if w.card, err = card(proc); err != nil {
			return w, fmt.Errorf("network: %w", err)
		}
	}
	if w.looks, err = unix.FanotifyInit(unix.FAN_CLASS_NOTIF|unix.FAN_CLOEXEC|unix.FAN_NONBLOCK|unix.FAN_UNLIMITED_QUEUE, unix.O_RDONLY|unix.O_CLOEXEC); err != nil {
		return w, err
	}
	if err := unix.FanotifyMark(w.looks, unix.FAN_MARK_ADD|unix.FAN_MARK_FILESYSTEM, unix.FAN_OPEN, unix.AT_FDCWD, proc); err != nil {
		return w, err
	}
	if w.lo, err = unix.Socket(unix.AF_PACKET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0); err != nil {
		return w, err
	}
	fp := unix.SockFprog{Len: uint16(len(refusals)), Filter: &refusals[0]}
	if err := unix.SetsockoptSockFprog(w.lo, unix.SOL_SOCKET, unix.SO_ATTACH_FILTER, &fp); err != nil {
		return w, err
	}
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		return w, err
	}
	const all = unix.ETH_P_ALL&0xff<<8 | unix.ETH_P_ALL>>8
	return w, unix.Bind(w.lo, &unix.SockaddrLinklayer{Protocol: all, Ifindex: lo.Index})
}

// card makes eth0, whose other end is the descriptor.
func card(proc string) (int, error) {
	fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return -1, err
	}
	r, err := unix.NewIfreq("eth0")
	if err != nil {
		return -1, err
	}
	r.SetUint16(unix.IFF_TUN | unix.IFF_NO_PI)
	if err := unix.IoctlIfreq(fd, unix.TUNSETIFF, r); err != nil {
		return -1, err
	}
	conf := proc + "/sys/net/ipv6/conf/eth0/"
	for _, n := range []string{"accept_dad", "autoconf", "accept_ra", "router_solicitations"} {
		_ = os.WriteFile(conf+n, []byte("0"), 0)
	}
	four, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	defer unix.Close(four)
	for _, s := range []struct {
		req  uint
		addr string
	}{{unix.SIOCSIFADDR, "10.0.2.15"}, {unix.SIOCSIFNETMASK, "255.255.255.0"}} {
		r, _ := unix.NewIfreq("eth0")
		if err := r.SetInet4Addr(net.ParseIP(s.addr).To4()); err != nil {
			return -1, err
		}
		if err := unix.IoctlIfreq(four, s.req, r); err != nil {
			return -1, err
		}
	}
	r, _ = unix.NewIfreq("eth0")
	r.SetUint16(unix.IFF_UP | unix.IFF_RUNNING)
	if err := unix.IoctlIfreq(four, unix.SIOCSIFFLAGS, r); err != nil {
		return -1, err
	}
	index, err := net.InterfaceByName("eth0")
	if err != nil {
		return -1, err
	}
	// Both ways out are routes without a gateway: 0.0.0.0/0 and ::/0.
	six := make([]byte, 16)
	copy(six, []byte{0xfd, 0x0f})
	six[15] = 2
	for _, m := range [][]byte{
		netlinkAddr(index.Index, six),
		netlinkRoute(unix.AF_INET, index.Index),
		netlinkRoute(unix.AF_INET6, index.Index),
	} {
		if err := netlink(m); err != nil {
			return -1, err
		}
	}
	return fd, nil
}

func attr(kind uint16, data []byte) []byte {
	b := binary.NativeEndian.AppendUint16(nil, uint16(4+len(data)))
	b = append(binary.NativeEndian.AppendUint16(b, kind), data...)
	return append(b, make([]byte, -len(b)&3)...)
}

func message(kind, flags uint16, body []byte) []byte {
	b := binary.NativeEndian.AppendUint32(nil, uint32(16+len(body)))
	b = binary.NativeEndian.AppendUint16(b, kind)
	b = binary.NativeEndian.AppendUint16(b, unix.NLM_F_REQUEST|unix.NLM_F_ACK|flags)
	return append(append(b, make([]byte, 8)...), body...)
}

func netlinkAddr(index int, addr []byte) []byte {
	b := []byte{unix.AF_INET6, 64, unix.IFA_F_NODAD, 0}
	b = append(binary.NativeEndian.AppendUint32(b, uint32(index)), attr(unix.IFA_ADDRESS, addr)...)
	return message(unix.RTM_NEWADDR, unix.NLM_F_CREATE, b)
}

func netlinkRoute(family byte, index int) []byte {
	b := []byte{family, 0, 0, 0, unix.RT_TABLE_MAIN, unix.RTPROT_BOOT, unix.RT_SCOPE_UNIVERSE, unix.RTN_UNICAST, 0, 0, 0, 0}
	return message(unix.RTM_NEWROUTE, unix.NLM_F_CREATE, append(b, attr(unix.RTA_OIF, binary.NativeEndian.AppendUint32(nil, uint32(index)))...))
}

func netlink(m []byte) error {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	return exchange(fd, m)
}

// exchange sends one message to the kernel and waits for its yes or no.
func exchange(fd int, m []byte) error {
	if err := unix.Sendto(fd, m, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return err
	}
	b := make([]byte, 16<<10)
	n, _, err := unix.Recvfrom(fd, b, 0)
	if err != nil {
		return err
	}
	if n >= 20 && binary.NativeEndian.Uint16(b[4:]) == unix.NLMSG_ERROR {
		if no := int32(binary.NativeEndian.Uint32(b[16:])); no != 0 {
			return syscall.Errno(-no)
		}
	}
	return nil
}

// sent is one thing the job sent out, "" when nothing waits. What the kernel says
// by itself on every network is left out.
func (w *wire) sent() string {
	for b := make([]byte, 64<<10); w.card >= 0; {
		n, err := unix.Read(w.card, b)
		if err == unix.EINTR {
			continue
		}
		if err != nil || n < 20 {
			return ""
		}
		p := b[:n]
		var to netip.Addr
		var kind byte
		var in []byte
		switch p[0] >> 4 {
		case 4:
			to, kind, in = netip.AddrFrom4([4]byte(p[16:20])), p[9], p[min(n, int(p[0]&15)*4):]
			if kind == unix.IPPROTO_IGMP {
				continue
			}
		case 6:
			if n < 40 {
				continue
			}
			to, kind, in = netip.AddrFrom16([16]byte(p[24:40])), p[6], p[40:]
			if kind == 0 && len(in) > 8 {
				kind, in = in[0], in[8:]
			}
			if kind == unix.IPPROTO_ICMPV6 && len(in) > 0 && in[0] >= 130 && in[0] != 144 {
				continue
			}
		}
		if (kind == unix.IPPROTO_TCP || kind == unix.IPPROTO_UDP) && len(in) >= 4 {
			return netip.AddrPortFrom(to, binary.BigEndian.Uint16(in[2:])).String()
		}
		return to.String()
	}
	return ""
}

// refused is a port of this machine that nobody in the guest listens on, "" when
// none was asked for.
func (w *wire) refused() string {
	b := make([]byte, 256)
	for {
		n, _, err := unix.Recvfrom(w.lo, b, 0)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return ""
		}
		p, at, kind := b[:n], 40, byte(0)
		if n < 20 {
			continue
		}
		if kind = p[9]; p[0]>>4 == 6 {
			kind = p[6]
		} else {
			at = int(p[0]&15) * 4
		}
		if kind == unix.IPPROTO_TCP {
			if n >= at+2 {
				return "tcp " + strconv.Itoa(int(binary.BigEndian.Uint16(p[at:])))
			}
			continue
		}
		at += 8 // what could not be delivered
		if n <= at {
			continue
		}
		if p[at]>>4 == 4 {
			at += int(p[at]&15) * 4
		} else {
			at += 40
		}
		if n >= at+4 {
			return "udp " + strconv.Itoa(int(binary.BigEndian.Uint16(p[at+2:])))
		}
	}
}

// refusals lets through only a refusal to connect, which is a reset that has no
// number of its own, and the news that nobody has a port.
var refusals = func() []unix.SockFilter {
	const (
		ld, ldb, ldxb = unix.BPF_LD | unix.BPF_W, unix.BPF_LD | unix.BPF_B, unix.BPF_LDX | unix.BPF_B | unix.BPF_MSH
		abs, ind      = unix.BPF_ABS, unix.BPF_IND
		jeq, jset     = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K
	)
	const yes, no = 29, 30
	at := 0
	op := func(code int, k uint32) unix.SockFilter {
		at++
		return unix.SockFilter{Code: uint16(code), K: k}
	}
	jump := func(code int, k uint32, t, f int) unix.SockFilter {
		at++
		return unix.SockFilter{Code: uint16(code), Jt: uint8(t - at), Jf: uint8(f - at), K: k}
	}
	return []unix.SockFilter{
		op(ldb|abs, 0),
		op(unix.BPF_ALU|unix.BPF_AND|unix.BPF_K, 0xf0),
		jump(jeq, 0x60, 16, 3),
		// 3: IPv4
		op(ldxb, 0),
		op(ldb|abs, 9),
		jump(jeq, unix.IPPROTO_TCP, 6, 10),
		op(ldb|ind, 13),
		jump(jset, 4, 8, no),
		op(ld|ind, 4),
		jump(jeq, 0, yes, no),
		// 10
		jump(jeq, unix.IPPROTO_ICMP, 11, no),
		op(ldb|ind, 0),
		jump(jeq, 3, 13, no),
		op(ldb|ind, 1),
		jump(jeq, 3, yes, no),
		op(unix.BPF_RET|unix.BPF_K, 0),
		// 16: IPv6
		op(ldb|abs, 6),
		jump(jeq, unix.IPPROTO_TCP, 18, 22),
		op(ldb|abs, 53),
		jump(jset, 4, 20, no),
		op(ld|abs, 44),
		jump(jeq, 0, yes, no),
		// 22
		jump(jeq, unix.IPPROTO_ICMPV6, 23, no),
		op(ldb|abs, 40),
		jump(jeq, 1, 25, no),
		op(ldb|abs, 41),
		jump(jeq, 4, yes, no),
		op(unix.BPF_RET|unix.BPF_K, 0),
		op(unix.BPF_RET|unix.BPF_K, 0),
		// 29
		op(unix.BPF_RET|unix.BPF_K, 256),
		op(unix.BPF_RET|unix.BPF_K, 0),
	}
}()

// seen passes on all that came through until now.
func (w *wire) seen(say func(Ending)) {
	w.mu.Lock() // so that nothing is read and not yet said when this returns
	defer w.mu.Unlock()
	if to := w.sent(); to != "" {
		say(Ending{Reach: "it uses the network (" + to + ")"})
	}
	if p := w.looked(); p != "" {
		say(Ending{Reach: "it looks at what other programs use (" + p + ")"})
	}
	for p := w.refused(); p != ""; p = w.refused() {
		if time.Since(w.asked[p]) > 100*time.Millisecond { // it may try until its own server is up
			w.asked[p] = time.Now()
			say(Ending{Refused: p})
		}
	}
}

// others matches what is below /proc about other programs: their sockets, locks,
// keys and shared memory. The rest is about the reader or how the machine is.
var others = regexp.MustCompile(`^/proc/(\d+(/task/\d+)?/net/((tcp|udp|udplite|raw|icmp)6?|unix|packet|netlink)|locks|keys|key-users|sysvipc/.*)$`)

// looked is the next such file that the job opened, "" when there is none.
func (w *wire) looked() string {
	b := make([]byte, 4096)
	for w.looks >= 0 {
		n, err := unix.Read(w.looks, b)
		if err == unix.EAGAIN || err == unix.EBADF {
			return ""
		}
		if err != nil || n <= 0 { // one file couldn't be shown, and more may wait
			continue
		}
		at := ""
		for len := uint32(0); n >= unix.FAN_EVENT_METADATA_LEN; b, n = b[len:], n-int(len) {
			e := (*unix.FanotifyEventMetadata)(unsafe.Pointer(&b[0]))
			if len = e.Event_len; e.Fd < 0 {
				continue
			}
			p, _ := os.Readlink(fmt.Sprintf("/proc/self/fd/%d", e.Fd))
			unix.Close(int(e.Fd))
			if at == "" && e.Pid != int32(os.Getpid()) && !w.freezers[int(e.Pid)] && others.MatchString(p) {
				at = p
			}
		}
		if at != "" {
			return at
		}
		b = make([]byte, 4096)
	}
	return ""
}

func (w *wire) watch(say func(Ending)) {
	fds := []unix.PollFd{{Fd: int32(w.looks), Events: unix.POLLIN}, {Fd: int32(w.lo), Events: unix.POLLIN}, {Fd: int32(w.card), Events: unix.POLLIN}} // poll passes over -1
	for {
		if _, err := unix.Poll(fds, -1); err != nil && err != unix.EINTR {
			say(Ending{Why: "guest: its network: " + err.Error()})
			return
		}
		w.seen(say)
	}
}

// --- the rest ---

// calls listens to the kernel's audit, which tells of the few calls that show a
// reach beyond the guest. Only the job's own processes have a login number, so
// only they are heard.
type calls struct {
	v    *View
	fd   int
	own  []string
	busy *os.File // when the freezer last called the kernel from inside the job
	over atomic.Bool
	mu   sync.Mutex     // one question at a time
	told chan error     // everything until the last question was heard, or why not
	ask  sync.WaitGroup // what the job's machine still has to answer
}

const equal, unequal = unix.AUDIT_EQUAL, unix.AUDIT_NOT_EQUAL

type is struct {
	field, op uint32
	value     int
}

// rule is struct audit_rule_data for one or more calls, always told at their end.
func rule(calls []int, fields ...is) []byte {
	var r struct {
		Flags, Action, Count uint32
		Mask                 [64]uint32
		Fields, Values, Ops  [64]uint32
		Len                  uint32
	}
	r.Flags, r.Action = unix.AUDIT_FILTER_EXIT, unix.AUDIT_ALWAYS
	for _, c := range calls {
		r.Mask[c/32] |= 1 << (c % 32)
	}
	for _, f := range append([]is{{unix.AUDIT_LOGINUID_SET, equal, 1}}, fields...) {
		r.Fields[r.Count], r.Ops[r.Count], r.Values[r.Count] = f.field, f.op, uint32(int32(f.value))
		r.Count++
	}
	return bytes.Clone(unsafe.Slice((*byte)(unsafe.Pointer(&r)), unsafe.Sizeof(r)))
}

// byProcess are the calls that name a process.
var byProcess = []int{
	unix.SYS_KILL, unix.SYS_TKILL, unix.SYS_TGKILL, unix.SYS_PIDFD_OPEN, unix.SYS_RT_SIGQUEUEINFO, unix.SYS_RT_TGSIGQUEUEINFO,
	unix.SYS_GETPGID, unix.SYS_GETSID, unix.SYS_PRLIMIT64, unix.SYS_SCHED_GETAFFINITY, unix.SYS_SCHED_SETAFFINITY,
	unix.SYS_SCHED_GETSCHEDULER, unix.SYS_SCHED_GETPARAM, unix.SYS_SCHED_GETATTR, unix.SYS_SCHED_SETSCHEDULER, unix.SYS_SCHED_SETPARAM,
	unix.SYS_SCHED_SETATTR, unix.SYS_SCHED_RR_GET_INTERVAL, unix.SYS_PROCESS_VM_READV, unix.SYS_PROCESS_VM_WRITEV, unix.SYS_SETPGID,
	unix.SYS_PTRACE, unix.SYS_GETPRIORITY, unix.SYS_SETPRIORITY, unix.SYS_IOPRIO_GET, unix.SYS_IOPRIO_SET, // these name it second
}

func rules() (out [][]byte) {
	exit := func(e syscall.Errno) is { return is{unix.AUDIT_EXIT, equal, -int(e)} }
	arg := func(n int, op uint32, v int) is { return is{unix.AUDIT_ARG0 + uint32(n), op, v} }
	return [][]byte{
		rule([]int{unix.SYS_CONNECT, unix.SYS_SENDTO, unix.SYS_SENDMSG, unix.SYS_SENDMMSG}, exit(syscall.ECONNREFUSED)),
		rule([]int{unix.SYS_BIND}, exit(syscall.EADDRNOTAVAIL)),
		rule([]int{unix.SYS_BIND, unix.SYS_LISTEN}, exit(0)),
		rule([]int{unix.SYS_FLOCK}, exit(0)),
		rule([]int{unix.SYS_FCNTL}, arg(1, unix.AUDIT_GREATER_THAN_OR_EQUAL, unix.F_GETLK), arg(1, unix.AUDIT_LESS_THAN_OR_EQUAL, unix.F_SETLKW), exit(0)),
		rule([]int{unix.SYS_FCNTL}, arg(1, unix.AUDIT_GREATER_THAN_OR_EQUAL, unix.F_OFD_GETLK), arg(1, unix.AUDIT_LESS_THAN_OR_EQUAL, unix.F_OFD_SETLKW), exit(0)),
		rule([]int{unix.SYS_FCNTL}, arg(1, equal, unix.F_SETLEASE), exit(0)),
		rule([]int{unix.SYS_FCNTL}, arg(1, equal, unix.F_NOTIFY), exit(0)),
		rule([]int{unix.SYS_FCNTL}, arg(1, equal, unix.F_SETOWN), exit(syscall.ESRCH)),
		rule([]int{unix.SYS_MOUNT, unix.SYS_MOVE_MOUNT}, exit(0)),
		rule(append(byProcess, unix.SYS_CAPGET), exit(syscall.ESRCH)),
		rule([]int{unix.SYS_SHMGET, unix.SYS_SEMGET, unix.SYS_MSGGET}, exit(syscall.ENOENT)),
		rule([]int{unix.SYS_MQ_OPEN, unix.SYS_ADD_KEY, unix.SYS_REQUEST_KEY, unix.SYS_PERF_EVENT_OPEN, unix.SYS_BPF}),
		rule([]int{unix.SYS_INOTIFY_ADD_WATCH, unix.SYS_FANOTIFY_MARK}),
		rule([]int{unix.SYS_OPENAT, unix.SYS_OPENAT2}, is{unix.AUDIT_INODE, equal, 1}), // the root of /proc
		rule([]int{unix.SYS_SOCKET}, arg(0, equal, unix.AF_NETLINK), arg(2, unequal, unix.NETLINK_ROUTE)),
		rule([]int{unix.SYS_SOCKET}, arg(0, unequal, unix.AF_UNIX), arg(0, unequal, unix.AF_INET), arg(0, unequal, unix.AF_INET6), arg(0, unequal, unix.AF_NETLINK), arg(0, unequal, unix.AF_ALG)),
	}
}

// audit has the kernel tell of them from now on. Processes that were there
// before are never heard.
func (v *View) audit(own []string, busy *os.File) (*calls, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_AUDIT)
	if err != nil {
		return nil, err
	}
	c := &calls{v: v, fd: fd, own: own, busy: busy, told: make(chan error, 1)}
	_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUFFORCE, 8<<20)
	for _, r := range rules() {
		if err := exchange(fd, message(unix.AUDIT_ADD_RULE, 0, r)); err != nil && err != syscall.EEXIST {
			unix.Close(fd)
			return nil, fmt.Errorf("a rule: %w", err)
		}
	}
	// struct audit_status: on, told to this process, and nobody is to be dropped.
	st := make([]byte, 40)
	for i, n := range []uint32{unix.AUDIT_STATUS_ENABLED | unix.AUDIT_STATUS_FAILURE | unix.AUDIT_STATUS_PID | unix.AUDIT_STATUS_BACKLOG_LIMIT, 1, 0, uint32(os.Getpid()), 0, 1 << 14} {
		binary.NativeEndian.PutUint32(st[4*i:], n)
	}
	if err := exchange(fd, message(unix.AUDIT_SET, 0, st)); err != nil {
		unix.Close(fd)
		return nil, err
	}
	go c.listen()
	return c, nil
}

// end lets another job be heard on this kernel.
func (c *calls) end() {
	c.over.Store(true)
	st := make([]byte, 40)
	binary.NativeEndian.PutUint32(st, unix.AUDIT_STATUS_PID)
	_ = unix.Sendto(c.fd, message(unix.AUDIT_SET, 0, st), 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK})
}

// heard returns once all that the job did until now has been looked at.
func (c *calls) heard() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := unix.Sendto(c.fd, message(unix.AUDIT_LAST_USER_MSG, 0, []byte("so far\x00")), 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return err
	}
	select {
	case err := <-c.told:
		c.ask.Wait()
		return err
	case <-time.After(10 * time.Second):
		return errors.New("the kernel doesn't say what it did")
	}
}

// event is what the kernel says of one call.
type event struct {
	call, exit, pid int
	args            [4]uint64
	saddr           []byte
	cwd             string
	paths           []string
}

func (c *calls) listen() {
	b := make([]byte, 64<<10)
	open := map[string]*event{}
	for {
		n, _, err := unix.Recvfrom(c.fd, b, 0)
		if c.over.Load() {
			unix.Close(c.fd)
			return
		}
		if err == unix.EINTR || err == nil && n < 16 {
			continue
		}
		if err != nil {
			c.told <- err
			return
		}
		switch kind, text := int(binary.NativeEndian.Uint16(b[4:])), b[16:n]; kind {
		case unix.NLMSG_ERROR:
		case unix.AUDIT_LAST_USER_MSG: // and was nothing dropped?
			if err := unix.Sendto(c.fd, message(unix.AUDIT_GET, 0, nil), 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
				c.told <- err
				return
			}
		case unix.AUDIT_GET:
			if len(text) < 28 || binary.NativeEndian.Uint32(text[24:]) != 0 {
				c.told <- errors.New("the kernel had more to say of it than could be heard")
				return
			}
			c.told <- nil
		default:
			c.record(open, kind, string(bytes.TrimRight(text, "\x00")))
		}
	}
}

func (c *calls) record(open map[string]*event, kind int, text string) {
	id, rest, ok := strings.Cut(text, "): ")
	if !ok {
		return
	}
	e := open[id]
	if e == nil {
		e = &event{}
		open[id] = e
	}
	if kind == unix.AUDIT_EOE {
		delete(open, id)
		if c.freezers(id) {
			return
		}
		// Its machine may take a while to answer, and what is yet to be heard
		// says less with every moment: its programs end, and close files.
		why, asks := c.reach(e)
		if why != "" {
			c.v.Reach(why)
		} else if asks != nil {
			c.ask.Go(func() {
				if why := asks(); why != "" {
					c.v.Reach(why)
				}
			})
		}
		return
	}
	for f := range strings.FieldsSeq(rest) {
		k, val, _ := strings.Cut(f, "=")
		num := func() int { n, _ := strconv.Atoi(val); return n }
		switch kind {
		case unix.AUDIT_SYSCALL:
			switch k {
			case "syscall":
				e.call = num()
			case "exit":
				e.exit = num()
			case "pid":
				e.pid = num()
			case "a0", "a1", "a2", "a3":
				e.args[k[1]-'0'], _ = strconv.ParseUint(val, 16, 64)
			}
		case unix.AUDIT_SOCKADDR:
			if k == "saddr" {
				e.saddr, _ = hex.DecodeString(val)
			}
		case unix.AUDIT_CWD, unix.AUDIT_PATH:
			if k != "cwd" && k != "name" {
				continue
			}
			p := strings.Trim(val, `"`)
			if p == val { // it is given in hex when it has odd characters
				b, _ := hex.DecodeString(val)
				p = string(b)
			}
			if k == "cwd" {
				e.cwd = p
			} else {
				e.paths = append(e.paths, p)
			}
		}
	}
}

// freezers is whether the freezer made a call, by its "audit(SECONDS.MILLIS:N".
// The job was held still all the while, and the calls of the time before were
// heard when that ended.
func (c *calls) freezers(id string) bool {
	_, at, _ := strings.Cut(id, "(")
	at, _, _ = strings.Cut(at, ":")
	ms, err := strconv.ParseInt(strings.Replace(at, ".", "", 1), 10, 64)
	b := make([]byte, 16)
	if _, err2 := c.busy.ReadAt(b, 0); err != nil || err2 != nil {
		return false // it hasn't worked yet
	}
	return int64(binary.NativeEndian.Uint64(b)) < ms && ms <= int64(binary.NativeEndian.Uint64(b[8:]))
}

// reach is what a call shows the job to need, "" when a guest has it.
// Asks finds out from its machine when that decides it.
func (c *calls) reach(e *event) (why string, asks func() string) {
	switch e.call {
	case unix.SYS_CONNECT, unix.SYS_SENDTO, unix.SYS_SENDMSG, unix.SYS_SENDMMSG:
		if len(e.saddr) > 2 && binary.NativeEndian.Uint16(e.saddr) == unix.AF_UNIX && e.saddr[2] == 0 {
			return fmt.Sprintf("it talks to %q on its machine", "@"+strings.TrimRight(string(e.saddr[3:]), "\x00")), nil
		}
	case unix.SYS_BIND:
		if e.exit != 0 {
			return "it uses an address of its machine", nil
		}
		if at := waits(e.saddr); at != "" {
			return "it can be reached from the network at " + at, nil
		}
		return "", func() string {
			for _, at := range takes(e.saddr) {
				if c.there(at, true) {
					return "it takes what a program on its machine has (" + at + ")"
				}
			}
			return ""
		}
	case unix.SYS_LISTEN:
		if at := listening(e.pid); at != "" {
			return "it can be reached from the network at " + at, nil
		}
	case unix.SYS_FLOCK, unix.SYS_FCNTL:
		if e.call == unix.SYS_FCNTL {
			switch e.args[1] {
			case unix.F_SETOWN:
				return "", c.process(int32(e.args[2]))
			case unix.F_SETLEASE, unix.F_NOTIFY:
				return "it waits for other programs to use a file", nil
			}
		}
		// Only the guest's kernel can say which file it is (LockNames). By now
		// the job may have closed it, and have another by that number.
		if len(e.paths) == 0 || e.paths[0] == "" {
			return "it locks a file, and which one can't be told", nil
		}
		if p := e.paths[0]; strings.HasPrefix(p, "/") && !strings.HasPrefix(p, "/memfd:") && !c.mine(p) {
			return "it locks " + p, nil
		}
	case unix.SYS_SHMGET, unix.SYS_SEMGET, unix.SYS_MSGGET, unix.SYS_MQ_OPEN:
		return "it looks for memory it shares with others on its machine", nil
	case unix.SYS_ADD_KEY, unix.SYS_REQUEST_KEY:
		return "it uses the keys kept by its machine's kernel", nil
	case unix.SYS_PERF_EVENT_OPEN, unix.SYS_BPF:
		return "it measures its machine", nil
	case unix.SYS_INOTIFY_ADD_WATCH, unix.SYS_FANOTIFY_MARK:
		for _, p := range e.paths {
			if !filepath.IsAbs(p) {
				p = filepath.Join(e.cwd, p)
			}
			if !c.mine(p) && !c.v.still(p) {
				return "it waits for changes to " + p, nil
			}
		}
	case unix.SYS_OPENAT, unix.SYS_OPENAT2:
		if slices.ContainsFunc(e.paths, func(p string) bool {
			p = filepath.Clean(p)
			return p == "/proc" || p == "." && e.cwd == "/proc" || p == "proc" && e.cwd == "/"
		}) {
			return "it lists the programs that run on its machine", nil
		}
	case unix.SYS_MOUNT, unix.SYS_MOVE_MOUNT:
		// What only shows a folder again, or changes how it is shown, has no news.
		const again = unix.MS_BIND | unix.MS_REMOUNT | unix.MS_MOVE | unix.MS_PRIVATE | unix.MS_SLAVE | unix.MS_SHARED | unix.MS_UNBINDABLE
		if (e.call == unix.SYS_MOVE_MOUNT || e.args[3]&again == 0) && slices.ContainsFunc(e.paths, func(p string) bool { return filepath.Base(p) == "proc" }) {
			return "it has a /proc of its own, where what it looks at isn't seen", nil
		}
	case unix.SYS_PTRACE, unix.SYS_GETPRIORITY, unix.SYS_SETPRIORITY, unix.SYS_IOPRIO_GET, unix.SYS_IOPRIO_SET:
		return "", c.process(int32(e.args[1]))
	case unix.SYS_CAPGET: // which one isn't told
		return "it asks what another process may do", nil
	case unix.SYS_SOCKET:
		return fmt.Sprintf("it opens a kind of socket a guest doesn't have (%d, %d)", e.args[0], e.args[2]), nil
	}
	if slices.Contains(byProcess, e.call) {
		return "", c.process(int32(e.args[0]))
	}
	return "", nil
}

// process is what it means that the job found no process n here: nothing when
// its machine has none either. When that can't answer, it may have one.
func (c *calls) process(n int32) func() string {
	return func() string {
		if n != 0 && c.there(fmt.Sprintf("process %d", n), true) {
			return fmt.Sprintf("it looks for process %d of its machine", max(n, -n))
		}
		return ""
	}
}

// there reports whether the job's machine has something in use, or what else to
// take for true when it doesn't say.
func (c *calls) there(what string, unanswered bool) bool {
	yes, err := c.v.home.InUse(what)
	return yes || err != nil && unanswered
}

func (c *calls) mine(p string) bool {
	return slices.ContainsFunc(c.own, func(o string) bool { return Under(p, o) }) || Under(p, "/dev") || Under(p, "/proc") || Under(p, "/sys")
}

// still reports whether p is among what doesn't change at home while a job runs.
func (v *View) still(p string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	for d := p; ; d = filepath.Dir(d) {
		if l := v.dirs[d]; l != nil {
			return l.Still
		}
		if d == filepath.Dir(d) {
			return false
		}
	}
}

// waits is the port that a program chose itself to be reached at from outside,
// by the address it took, "" for a port the kernel picked or one that only its
// own machine reaches.
func waits(saddr []byte) string {
	var at netip.Addr
	switch {
	case len(saddr) >= 8 && binary.NativeEndian.Uint16(saddr) == unix.AF_INET:
		at = netip.AddrFrom4([4]byte(saddr[4:8]))
	case len(saddr) >= 24 && binary.NativeEndian.Uint16(saddr) == unix.AF_INET6:
		at = netip.AddrFrom16([16]byte(saddr[8:24])).Unmap()
	default:
		return ""
	}
	port := binary.BigEndian.Uint16(saddr[2:])
	if port == 0 || at.IsLoopback() {
		return ""
	}
	return "port " + strconv.Itoa(int(port))
}

// takes is what a program that takes an address of this machine keeps others
// from having: nothing when the kernel picked it. Whether a port is for tcp or udp
// isn't told.
func takes(saddr []byte) []string {
	if len(saddr) < 4 {
		return nil
	}
	switch binary.NativeEndian.Uint16(saddr) {
	case unix.AF_UNIX:
		if saddr[2] == 0 {
			return []string{"unix @" + strings.ReplaceAll(string(saddr[3:]), "\x00", "@")}
		}
	case unix.AF_INET, unix.AF_INET6:
		if port := binary.BigEndian.Uint16(saddr[2:]); port != 0 {
			return []string{fmt.Sprintf("tcp %d", port), fmt.Sprintf("udp %d", port)}
		}
	}
	return nil
}

// listening is an address where a process can be reached from outside, "" when
// only its own machine reaches it.
func listening(pid int) string {
	for _, f := range []string{"tcp", "tcp6"} {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, f))
		if err != nil {
			return "a port, by a program that has ended" // which one can no longer be told
		}
		for l := range strings.Lines(string(b)) {
			c := strings.Fields(l)
			if len(c) < 4 || c[3] != "0A" {
				continue
			}
			at, port, _ := strings.Cut(c[1], ":")
			// The kernel shows an address as numbers of its own byte order.
			if local := strings.HasSuffix(at, "7F") && len(at) == 8 || at == "00000000000000000000000001000000" || strings.HasPrefix(at, "0000000000000000FFFF0000") && strings.HasSuffix(at, "7F"); !local {
				n, _ := strconv.ParseUint(port, 16, 16)
				return "port " + strconv.FormatUint(n, 10)
			}
		}
	}
	return ""
}

// left is what the job leaves in its machine's memory for others to find by a
// number, "" when nothing.
func left(proc string) string {
	for _, k := range []string{"shm", "sem", "msg"} {
		if b, _ := os.ReadFile(proc + "/sysvipc/" + k); strings.Count(string(b), "\n") > 1 {
			return "it leaves shared memory on its machine"
		}
	}
	return ""
}
