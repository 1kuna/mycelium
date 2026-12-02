package myce

import (
	"maps"
	"time"
)

func (q *Queue) jobUploadMarker(hash string) (time.Time, bool) {
	if at, ok := q.s.AttemptOutputUploads[hash]; ok {
		return at, true
	}
	at, ok := q.s.JobInputUploads[hash]
	return at, ok
}
func (q *Queue) jobUploadMarkers() map[string]time.Time {
	markers := maps.Clone(q.s.JobInputUploads)
	if markers == nil {
		markers = map[string]time.Time{}
	}
	maps.Copy(markers, q.s.AttemptOutputUploads)
	return markers
}
