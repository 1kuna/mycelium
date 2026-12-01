package jobfiles

import "time"

type UploadKind uint8

const (
	ImportUpload UploadKind = iota
	InputUpload
	OutputUpload
	BundleUpload
)

type UploadMark struct {
	At    time.Time
	Owned bool
}

type UploadMarks struct {
	Input, Output, Bundle UploadMark
}

// Record names the owner before a write can leave recoverable bytes. An
// existing import remains independent of jobs that only reuse its digest.
func (m UploadMarks) Record(kind UploadKind, created bool, now time.Time) UploadMarks {
	switch kind {
	case BundleUpload:
		if created && !m.Bundle.Owned {
			m.Bundle = UploadMark{At: now, Owned: true}
		}
	case InputUpload:
		if created && !m.Input.Owned {
			m.Input.Owned = true
		}
	case OutputUpload:
		if !m.Output.Owned && (created || m.Input.Owned) {
			m.Output = UploadMark{At: m.Input.At, Owned: true}
			m.Input = UploadMark{}
		}
	default:
		m = UploadMarks{}
	}
	return m
}

// Publish replaces only existing upload custody. Published attempt output
// keeps its marker until the queue owns a final reference or retires the bytes.
func (m UploadMarks) Publish(kind UploadKind, now time.Time) UploadMarks {
	if kind != InputUpload && kind != OutputUpload {
		return UploadMarks{}
	}
	last := m.Input
	if m.Output.Owned {
		last = m.Output
	}
	promote := kind == OutputUpload && m.Input.Owned && !m.Output.Owned
	if (!last.Owned || last.At.Equal(now)) && !promote {
		return m
	}
	if promote {
		m.Output = UploadMark{Owned: true}
		m.Input = UploadMark{}
	}
	if m.Output.Owned {
		m.Output.At = now
	}
	if m.Input.Owned {
		m.Input.At = now
	}
	return m
}
