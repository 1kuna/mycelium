package myce

import "net/http"

func (s *FileStore) serveUpload(w http.ResponseWriter, r *http.Request) {
	API{Queue: &Queue{files: s, clock: s.clock}}.serveJobFilesUpload(w, r)
}
