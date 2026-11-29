package main

import (
	"flag"
	"io"
	"reflect"
	"testing"
)

func TestParseJobFlags(t *testing.T) {
	f := flag.NewFlagSet("job", flag.ContinueOnError)
	number := f.Int("number", 0, "")
	json := f.Bool("json", true, "")
	var values []string
	f.Func("value", "", func(value string) error {
		values = append(values, value)
		return nil
	})
	err := parseJobFlags(f, []string{"--value=first", "one", "--number", "-2", "two",
		"--json=false", "--value", "-", "--", "--json", "three"})
	if err != nil || *number != -2 || *json || !reflect.DeepEqual(values, []string{"first", "-"}) ||
		!reflect.DeepEqual(f.Args(), []string{"one", "two", "--json", "three"}) {
		t.Fatalf("incorrect option or selector order: %+v %v", f.Args(), err)
	}

	for _, args := range [][]string{{"one", "--number"}, {"one", "--unknown"}, {"one", "---json"}, {"one", "--=2"}} {
		f := flag.NewFlagSet("job", flag.ContinueOnError)
		f.SetOutput(io.Discard)
		f.Int("number", 0, "")
		f.Bool("json", false, "")
		if err := parseJobFlags(f, args); err == nil {
			t.Errorf("accepted malformed options %q", args)
		}
	}
}
