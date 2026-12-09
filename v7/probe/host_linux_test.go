package probe

import (
	"os"
	"testing"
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
	pressure.read() // an idle host and a host with an actual PSI event both work
}
