package probe

import (
	"os"
	"testing"
	"time"
)

func TestLinuxPressureNotification(t *testing.T) {
	if f, err := os.OpenFile("/proc/pressure/memory", os.O_RDWR, 0); err == nil {
		f.Close()
	} else {
		t.Skipf("kernel PSI is unavailable to this process: %v", err)
	}
	pressure := openPressure()
	if pressure.file == nil {
		t.Fatal("kernel did not accept the full memory pressure notification")
	}
	defer pressure.file.Close()
	pressure.read(time.Now()) // an idle host and a host with an actual PSI event both work
}

// The kernel notifies once per window. Readings between two notifications of
// one continuous stall must not reopen admission.
func TestLinuxStallLastsItsWindow(t *testing.T) {
	f, err := os.Open(os.DevNull) // never reports POLLPRI
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	now := time.Now()
	pressure := pressureReading{file: f, until: now.Add(pressureWindow)}
	if !pressure.read(now.Add(pressureWindow/2)) || pressure.read(now.Add(pressureWindow)) {
		t.Fatal("a stall must stay current for exactly its notification window")
	}
}
