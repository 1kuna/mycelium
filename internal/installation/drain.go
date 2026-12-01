package installation

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// DrainStatus is the queue's policy observation. CanDrain means the caller
// verified the matching local session, compatible protocols, and no custody.
// Quiescent means the queue observed custody clear under the current policy.
type DrainStatus struct {
	Mode, Owner         string
	Updated             time.Time
	CanDrain, Quiescent bool
	Unregistered        bool
}

type DrainQueue interface {
	Observe(ctx context.Context, host string) (DrainStatus, error)
	Drain(ctx context.Context, host string, before DrainStatus, owner string) (DrainStatus, error)
	Resume(ctx context.Context, host string, owned DrainStatus) error
}

type DrainRecovery struct {
	State, Host, Name string
	Queue             DrainQueue
}

var ErrDrainChanged = errors.New("enrollment drain ownership changed")

type drainReceipt struct {
	Host    string    `json:"host"`
	Name    string    `json:"name"`
	Owner   string    `json:"drain_owner,omitempty"`
	Intent  bool      `json:"intent,omitempty"`
	Updated time.Time `json:"updated_at"`
}

func (d DrainRecovery) path() string {
	return filepath.Join(d.State, "enrollment-resume.json")
}

func (d DrainRecovery) read() (drainReceipt, error) {
	var saved drainReceipt
	err := readJSON(d.path(), &saved)
	if errors.Is(err, os.ErrNotExist) {
		return saved, nil
	}
	if err != nil {
		return saved, err
	}
	if saved.Host != d.Host || saved.Name != d.Name ||
		saved.Intent && saved.Owner == "" || !saved.Intent && saved.Updated.IsZero() {
		return saved, errors.New("invalid enrollment resume receipt; preserve maintenance and inspect installation")
	}
	return saved, nil
}

// Recover adopts an interrupted request only if the queue proves its owner
// and, for a completed receipt, its exact revision.
func (d DrainRecovery) Recover(ctx context.Context) (DrainStatus, error) {
	saved, err := d.read()
	if err != nil || saved.Host == "" {
		return DrainStatus{}, err
	}
	current, err := d.Queue.Observe(ctx, d.Host)
	if err != nil {
		return DrainStatus{}, err
	}
	switch current.Mode {
	case "enabled", "disabled":
		return DrainStatus{}, removeDurable(d.path())
	case "drained":
		if saved.Owner != "" && current.Owner == saved.Owner && !current.Updated.IsZero() &&
			(saved.Intent || saved.Updated.Equal(current.Updated)) {
			if saved.Intent {
				return current, d.save(current, false)
			}
			return current, nil
		}
	}
	return DrainStatus{}, ErrDrainChanged
}

// Start records an intent before the compare-and-set request. A lost response
// leaves the intent for Recover instead of minting a second owner on retry.
func (d DrainRecovery) Start(ctx context.Context, owner string) (DrainStatus, error) {
	if owner == "" || d.Host == "" || d.Name == "" {
		return DrainStatus{}, errors.New("enrollment drain requires an installation identity and owner")
	}
	if err := privateDirectory(d.State); err != nil {
		return DrainStatus{}, err
	}
	owned, err := d.Recover(ctx)
	if err != nil || owned.Owner != "" {
		return owned, err
	}
	before, err := d.Queue.Observe(ctx, d.Host)
	if err != nil {
		return DrainStatus{}, err
	}
	if before.Mode == "drained" || before.Mode == "disabled" {
		before.Owner, before.Updated = "", time.Time{}
		return before, nil
	}
	if !before.CanDrain {
		return DrainStatus{}, errors.New("worker custody is not clear for enrollment")
	}
	beforeOwner := before
	beforeOwner.Owner = owner
	if err := d.save(beforeOwner, true); err != nil {
		return DrainStatus{}, err
	}
	next, err := d.Queue.Drain(ctx, d.Host, before, owner)
	if err != nil {
		return DrainStatus{}, err
	}
	if next.Mode != "drained" || next.Owner != owner || next.Updated.IsZero() {
		return DrainStatus{}, errors.New("queue did not confirm enrollment drain ownership")
	}
	return next, d.save(next, false)
}

func (d DrainRecovery) save(status DrainStatus, intent bool) error {
	return saveJSON(d.path(), drainReceipt{
		Host: d.Host, Name: d.Name, Owner: status.Owner, Intent: intent, Updated: status.Updated,
	})
}

// Finish resumes only an owned revision. An ambiguous response retains the
// receipt so Recover can observe whether the queue committed the request.
func (d DrainRecovery) Finish(ctx context.Context, owned DrainStatus) error {
	if owned.Owner == "" || owned.Updated.IsZero() {
		return nil
	}
	saved, err := d.read()
	if err != nil {
		return err
	}
	if owned.Mode != "drained" || saved.Intent || saved.Owner != owned.Owner || !saved.Updated.Equal(owned.Updated) {
		return errors.New("refusing to resume an unproven enrollment drain")
	}
	if err := d.Queue.Resume(ctx, d.Host, owned); err != nil {
		return err
	}
	return removeDurable(d.path())
}
