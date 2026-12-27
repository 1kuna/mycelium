package contract

import (
	"encoding/json"
	"reflect"
	"testing"
)

// A machine that takes the queue over rebuilds jobs for the same GPUs and
// projects as its home: an empty list means none, and no list means the default.
func TestSettingsReachWhoTakesOver(t *testing.T) {
	for _, home := range []NodeConfig{
		{Planner: "plan", RebuildFor: []string{"cuda"}, RebuildOnly: []string{"p"}, Shadow: "pour", NotifyAllow: []string{"h"}, FileRetention: 1},
		{RebuildFor: []string{}, RebuildOnly: []string{}},
		{},
	} {
		sent, err := json.Marshal(home.Settings())
		if err != nil {
			t.Fatal(err)
		}
		var got QueueSettings
		if err := json.Unmarshal(sent, &got); err != nil {
			t.Fatal(err)
		}
		var next NodeConfig
		if next.Use(got); !reflect.DeepEqual(next, home) {
			t.Errorf("home %+v, next %+v", home, next)
		}
	}
}
