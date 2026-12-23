package api

import (
	"net/http"
	"strings"
)

// attachedHeader names the attached computer whose own key sent a request.
// Only attachedMachine sets it.
const attachedHeader = "X-Myce-Attached"

func attachOpen(path string) bool {
	return path == "/api/attach/knock" || path == "/api/attach/pair" || path == "/attach" || path == "/attach/myce" || path == "/api/attach/door"
}

// attachedMachine admits a computer by the key it made when its owner
// approved it. The approval is the trust decision: from then on it is a
// member like any other, and only its key differs, so it can be removed
// without changing the fleet's token.
func (s *server) attachedMachine(r *http.Request) (ok, removed bool) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.o.Attached == nil {
		return false, false
	}
	machine, removed := s.o.Attached(r.Context(), bearer)
	if machine == "" || removed {
		return false, removed
	}
	r.Header.Set(attachedHeader, machine)
	return true, false
}
