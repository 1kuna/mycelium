// Package feedback handles short private workflow observations. Feedback is
// separate from queue work, scheduling, and notification delivery.
package feedback

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode"
)

const (
	Path      = "/api/feedback"
	BodyLimit = 8192
)

type Observation struct {
	Outcome     string `json:"outcome"`
	Observed    string `json:"observed"`
	Impact      string `json:"impact"`
	Expectation string `json:"expectation,omitempty"`
	Workaround  string `json:"workaround,omitempty"`
	Job         string `json:"job,omitempty"`
	Suggestion  string `json:"suggestion,omitempty"`
	Topic       string `json:"topic,omitempty"`
}

type Report struct {
	Observation
	Version    string `json:"version"`
	Submission string `json:"submission"`
}

type Receipt struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

func Decode(r io.Reader, dest any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(dest); err != nil || d.Decode(new(any)) != io.EOF {
		return errors.New("provide one JSON object with the documented feedback fields")
	}
	return nil
}

func (r *Report) Validate() error {
	for _, f := range []struct {
		name     string
		text     *string
		required bool
	}{
		{"outcome", &r.Outcome, true}, {"observed", &r.Observed, true}, {"impact", &r.Impact, true},
		{"expectation", &r.Expectation, false}, {"workaround", &r.Workaround, false},
		{"suggestion", &r.Suggestion, false}, {"topic", &r.Topic, false},
	} {
		s := strings.TrimSpace(*f.text)
		*f.text = s
		if s == "" && f.required {
			return fmt.Errorf("%s is required", f.name)
		}
		if len(s) > 500 || strings.ContainsFunc(s, unicode.IsControl) {
			return fmt.Errorf("%s must be a single line of at most 500 bytes", f.name)
		}
	}
	if !identifier.MatchString(r.Submission) || !identifier.MatchString(r.Version) || (r.Job != "" && !identifier.MatchString(r.Job)) {
		return errors.New("submission, version and optional job reference must be identifiers")
	}
	b, _ := json.Marshal(r)
	if len(b) > BodyLimit {
		return errors.New("feedback is too long")
	}
	return nil
}

func (r Report) ID() string {
	b, _ := json.Marshal(r)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func (r Report) GroupID() string {
	label := r.Topic
	if label == "" {
		label = r.Outcome
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.ToLower(strings.Join(strings.Fields(label), " ")))))
}

// Contains checks authored fields before a credential can reach either spool.
func (r Report) Contains(text string) bool {
	for _, value := range []string{r.Outcome, r.Observed, r.Impact, r.Expectation,
		r.Workaround, r.Job, r.Suggestion, r.Topic, r.Version, r.Submission} {
		if strings.Contains(value, text) {
			return true
		}
	}
	return false
}

func ValidID(id string) bool {
	_, err := hex.DecodeString(id)
	return len(id) == 64 && err == nil
}
