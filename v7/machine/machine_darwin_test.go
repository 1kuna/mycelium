package machine

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestUndoRemovesLegacyNetworkExemptionWithoutARecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "local-network.plist")
	const plist = `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>AllowedWiFiLocalNetworkAddresses</key><array><string>10.0.0.0/8</string><string>172.16.0.0/12</string><string>192.168.0.0/16</string><string>169.254.0.0/16</string><string>fc00::/7</string><string>fe80::/10</string></array>
<key>AllowedEthernetLocalNetworkAddresses</key><array><string>192.0.2.0/24</string></array>
</dict></plist>`
	if err := os.WriteFile(path, []byte(plist), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err := removeLegacyNetworkExemptions(t.Context(), path); err != nil || !changed {
		t.Fatalf("legacy cleanup: changed=%t, %v", changed, err)
	}
	out, err := run(t.Context(), "/usr/bin/plutil", "-convert", "json", "-o", "-", path)
	if err != nil || strings.Contains(out, "AllowedWiFi") || !strings.Contains(out, "192.0.2.0") {
		t.Fatalf("wrong preferences left after cleanup: %s, %v", out, err)
	}
	if changed, err := removeLegacyNetworkExemptions(t.Context(), path); err != nil || changed {
		t.Fatalf("second cleanup: changed=%t, %v", changed, err)
	}
}

func TestConnectivityChecksLeadStatusWithBlockedLastItem(t *testing.T) {
	first := connectivityItems()
	if len(first) != 2 || first[0].Name != "Wi-Fi" || first[1].Name != "Remote Login" ||
		first[0].Limit != 0 || first[1].Limit != 0 {
		t.Fatal("Wi-Fi and Remote Login must run first without an item deadline")
	}
	var checked []string
	healthy := func(name string) Item {
		return Item{Name: name, Check: func(context.Context) error {
			checked = append(checked, name)
			return nil
		}}
	}
	unblock, started := make(chan struct{}), make(chan struct{})
	defer close(unblock)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	early := Reconcile(ctx, []Item{healthy(first[0].Name), healthy(first[1].Name)})
	path := filepath.Join(t.TempDir(), "status.json")
	_, err := checkAndReport(ctx, path, "test", early, []Item{
		healthy("worker service"),
		{Name: "silence", Limit: 100 * time.Millisecond, Check: func(context.Context) error {
			close(started)
			<-unblock
			return nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	default:
		t.Fatal("the blocking check never started")
	}
	want := []string{"Wi-Fi", "Remote Login", "worker service"}
	if !slices.Equal(checked, want) || ctx.Err() != nil {
		t.Fatalf("checks ran in order %v, want %v (run context: %v)", checked, want, ctx.Err())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var status Status
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	if status.At.IsZero() || !slices.Equal(status.Findings, []Finding{
		{Name: "Wi-Fi", State: OK}, {Name: "Remote Login", State: OK},
		{Name: "worker service", State: OK},
		{Name: "silence", State: Failed, Detail: "machine check exceeded its time limit"},
	}) {
		t.Fatalf("unexpected status: %+v", status)
	}
}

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

func TestPowerChanges(t *testing.T) {
	const both = "Capabilities for AC Power:\n autorestart\n autorestartatconnect\n"
	const older = "Capabilities for AC Power:\n autorestart\n"
	const awake = "AC Power:\n Sleep On Power Button 1\n womp 1\n sleep 0\n displaysleep 0\n"
	for _, tt := range []struct {
		name, capabilities, custom string
		want                       []powerSetting
	}{
		{"migrate after power failure", both, awake + " autorestart 1\n autorestartatconnect 0\n", []powerSetting{{startOnConnect, "1"}}},
		{"already starts on connection", both, awake + " autorestart 0\n autorestartatconnect 1\n", nil},
		{"advertised but unset", both, awake + " autorestart 1\n", []powerSetting{{startOnConnect, "1"}}},
		{"older Mac", older, awake + " autorestart 0\n", []powerSetting{{startAfterLoss, "1"}}},
		{"match the whole capability", older + " noautorestartatconnect\n", awake + " autorestart 1\n", nil},
		{"missing unsupported settings", "", "AC Power:\n sleep 0\n", nil},
		{"repair only drift", both, "AC Power:\n womp 0\n sleep 10\n displaysleep 0\n autorestartatconnect 1\n", []powerSetting{{"sleep", "0"}, {"womp", "1"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := powerChanges(tt.capabilities, powerValues(tt.custom)); !slices.Equal(got, tt.want) {
				t.Errorf("changes = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIdlePreferenceDefaults(t *testing.T) {
	for _, p := range idlePreferences {
		if !p.disabled("0") || p.disabled("300") {
			t.Errorf("%s does not distinguish Never from a timer", p.name)
		}
	}
	if idlePreferences[0].disabled("") || idlePreferences[1].disabled("") || !idlePreferences[2].disabled("") {
		t.Error("only automatic logout defaults to off")
	}
}

func TestIdleRepairRemembersOriginalValues(t *testing.T) {
	worker, login, logout := idlePreferences[0], idlePreferences[1], idlePreferences[2]
	before := rememberIdle(nil, []idleChange{{worker, ""}, {login, "120"}})
	later := rememberIdle(before, []idleChange{{worker, "60"}, {login, "300"}, {logout, "450.5"}})
	if want := map[string]string{worker.key: "", login.key: "120", logout.key: "450.5"}; !maps.Equal(later, want) {
		t.Errorf("undo values = %v, want %v", later, want)
	}
	if len(before) != 2 {
		t.Errorf("repair changed the previous record: %v", before)
	}
}

func TestDedicationRequiresUndoBeforeChangingWorkerAccounts(t *testing.T) {
	for _, record := range []Record{
		{User: "first-worker"},
		{User: "first-worker", IdleBefore: map[string]string{workerSaverTime: "120"}},
	} {
		if err := record.checkInstallUser("first-worker"); err != nil {
			t.Fatalf("same account cannot repair its dedication: %v", err)
		}
		if err := record.checkInstallUser("second-worker"); err == nil || !strings.Contains(err.Error(), "myce dedicate --undo") {
			t.Fatalf("account change should require undo first, got %v", err)
		}
	}
}

func TestMissingIdlePreferenceDistinguishesReadFailure(t *testing.T) {
	for _, message := range []string{
		"Error: Domain 'com.apple.screensaver' not found.",
		"Error: Could not find key 'idleTime' in domain 'com.apple.screensaver'.",
		"The domain/default pair of (com.apple.screensaver, idleTime) does not exist",
	} {
		if !missingIdlePreference(message) {
			t.Errorf("did not recognize an absent value: %s", message)
		}
	}
	if missingIdlePreference("sudo: a password is required") {
		t.Fatal("treated a permissions failure as an absent preference")
	}
}

func TestUndoStartupPower(t *testing.T) {
	for _, tt := range []struct {
		name, custom, current string
		want                  powerSetting
	}{
		{"restore after power failure", " autorestart 1\n autorestartatconnect 0\n", startOnConnect, powerSetting{startAfterLoss, "1"}},
		{"restore never on newer Mac", " autorestart 0\n autorestartatconnect 0\n", startOnConnect, powerSetting{startOnConnect, "0"}},
		{"restore never on older Mac", " autorestart 0\n", startAfterLoss, powerSetting{startAfterLoss, "0"}},
		{"restore always", " autorestart 0\n autorestartatconnect 1\n", startAfterLoss, powerSetting{startOnConnect, "1"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			before := startupPower(powerValues(tt.custom))
			if got, err := startupPowerUndo(before, tt.current); err != nil || got != tt.want {
				t.Errorf("undo %s from %s = %v, %v, want %v", before, tt.current, got, err, tt.want)
			}
			if got, err := startupPowerUndo(before, before); err != nil || got != (powerSetting{}) {
				t.Errorf("undo retry = %v, %v, want no writes", got, err)
			}
		})
	}
	if got, err := startupPowerUndo("", startAfterLoss); err != nil || got != (powerSetting{}) {
		t.Errorf("legacy undo = %v, %v, want no writes", got, err)
	}
}

func TestShareCheckSaysWhyItIsNotMounted(t *testing.T) {
	m := mac{uid: "0"} // no such login session, so no helper is loaded
	if err := m.checkShare(t.Context(), t.TempDir()); err == nil || !strings.Contains(err.Error(), "helper is not loaded") {
		t.Error(err)
	}
	for code, want := range map[string]string{
		"68: EX_NOHOST":   "can't be found",
		"75: EX_TEMPFAIL": "did not finish",
		"77: EX_NOPERM":   "rejected the saved login",
		"80":              "code 80",
		"(never exited)":  "still trying",
	} {
		if got := remountReason("\truns = 4\n\tlast exit code = " + code + "\n\tstate = active"); !strings.Contains(got, want) {
			t.Errorf("%s: %s", code, got)
		}
	}
}
