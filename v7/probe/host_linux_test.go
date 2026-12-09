package probe

import "testing"

func TestPressureRequiresNewFullStall(t *testing.T) {
	var pressure pressureReading
	for _, reading := range []struct {
		full string
		want bool
	}{
		{"full avg10=0.21 avg60=0.06 avg300=0.01 total=1000", false},
		{"full avg10=0.21 avg60=0.06 avg300=0.01 total=1000", false},
		{"full avg10=0.00 avg60=0.00 avg300=0.00 total=1200", true},
		{"full avg10=0.02 avg60=0.00 avg300=0.00 total=1200", false},
	} {
		if got := pressure.observe(reading.full); got != reading.want {
			t.Fatalf("%s: pressure %t, want %t", reading.full, got, reading.want)
		}
	}
}
