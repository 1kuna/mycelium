package machine

import "testing"

func TestAudibleNamesOutputsThatCanMakeSound(t *testing.T) {
	mute := func(element uint32, v float32) control { return control{Mute: true, Element: element, Value: v} }
	volume := func(element uint32, v float32) control { return control{Element: element, Value: v} }
	for _, c := range []struct {
		name     string
		controls []control
		silent   bool
	}{
		{"muted at full volume", []control{mute(0, 1), volume(0, 1)}, true},
		{"unmuted at zero", []control{mute(0, 0), volume(0, 0)}, true},
		{"turned up", []control{mute(0, 0), volume(0, 0.1)}, false},
		{"both channels at zero", []control{volume(1, 0), volume(2, 0)}, true},
		{"one channel up", []control{volume(1, 0), volume(2, 0.1)}, false},
		{"one channel without a control", []control{volume(1, 0)}, false},
		{"display without a volume", nil, false},
	} {
		speaker := output{name: "Speaker", channels: 2, Controls: []control{mute(0, 1)}}
		err := audible([]output{speaker, {name: "Other", channels: 2, Controls: c.controls}})
		if (err == nil) != c.silent || err != nil && err.Error() != "Other can make sound" {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
