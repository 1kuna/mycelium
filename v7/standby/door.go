package standby

import (
	"io"
	"net/http"
	"strconv"
)

// TermHeader counts the takeovers before the queue that answers.
const TermHeader = "Myce-Queue-Term"

// Door holds every reply until Confirm. If this machine turns out not to lead,
// it says nothing at all and the caller asks another.
func (n *Node) Door(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d := &door{ResponseWriter: w, n: n, term: n.Raft.CurrentTerm()}
		h.ServeHTTP(d, r)
		d.pass() // a reply without a body
	})
}

type door struct {
	http.ResponseWriter
	n      *Node
	term   uint64
	status int
	open   bool
	whole  bool // the reply announced its length, so nothing decided later is in it
}

func (d *door) Unwrap() http.ResponseWriter { return d.ResponseWriter }

func (d *door) WriteHeader(status int) {
	if status < 200 { // says only that the request arrived
		d.ResponseWriter.WriteHeader(status)
		return
	}
	if d.status == 0 {
		d.status = status
	}
}

func (d *door) pass() {
	if d.open && d.whole {
		return
	}
	if err := d.n.Confirm(); err != nil {
		panic(http.ErrAbortHandler)
	}
	if !d.open {
		d.Header().Set(TermHeader, strconv.FormatUint(d.term, 10))
		d.open, d.whole = true, d.Header().Get("Content-Length") != ""
		d.ResponseWriter.WriteHeader(max(d.status, http.StatusOK))
	}
}

func (d *door) Write(b []byte) (int, error) {
	d.pass()
	return d.ResponseWriter.Write(b)
}

// ReadFrom keeps the kernel's own copy for a file of known length.
func (d *door) ReadFrom(r io.Reader) (int64, error) {
	d.pass()
	if d.whole {
		return io.Copy(d.ResponseWriter, r)
	}
	return io.Copy(struct{ io.Writer }{d}, r)
}

func (d *door) Flush() {
	d.pass()
	http.NewResponseController(d.ResponseWriter).Flush()
}
