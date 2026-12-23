package machine

import (
	"strings"
	"testing"
)

func TestSavedLoginMatchesMacOSFormat(t *testing.T) {
	// The mask of "test" as macOS writes it: 12 bytes, zero padded.
	want := []byte{0x7d ^ 't', 0x89 ^ 'e', 0x52 ^ 's', 0x23 ^ 't', 0xd2, 0xbc, 0xdd, 0xea, 0xa3, 0xb9, 0x1f, 0x7d}
	if got := encodeLogin("test"); string(got) != string(want) {
		t.Errorf("got %x, want %x", got, want)
	}
	for _, password := range []string{"a", "elevenchars", "twelve chars", "a much longer password é"} {
		if got := decodeLogin(encodeLogin(password)); got != password {
			t.Errorf("round trip changed %q", password)
		}
	}
}

func TestPowerDriftNamesTheSetting(t *testing.T) {
	const good = "AC Power:\n Sleep On Power Button 1\n autorestartatconnect 1\n womp                 1\n sleep                0\n displaysleep         0\n autorestart          1\n"
	if err := powerDrift(good); err != nil {
		t.Error(err)
	}
	err := powerDrift(strings.Replace(good, " sleep                0", " sleep                10", 1))
	if err == nil || err.Error() != "sleep is 10, want 0" {
		t.Error(err)
	}
}
