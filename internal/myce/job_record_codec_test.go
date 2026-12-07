package myce

import "testing"

// Settled rows written by r6.77 and earlier keep their "$refs" form until
// history retention removes them. Each pair is that writer's exact output and
// the ordinary job JSON every reader must see.
func TestJobRecordSharedValuesExpand(t *testing.T) {
	for _, c := range []struct{ stored, want string }{
		{`{"$refs":["0123456789abcdef0123"],"a":{"$ref":0},"b":{"$ref":0},"c":{"$ref":0}}`,
			`{"a":"0123456789abcdef0123","b":"0123456789abcdef0123","c":"0123456789abcdef0123"}`},
		{`{"$refs":[{"k":"0123456789abcdef0123","v":[1,2,3]}],"x":{"$ref":0},"y":[{"$ref":0}],"z":"0123456789abcdef0123"}`,
			`{"x":{"k":"0123456789abcdef0123","v":[1,2,3]},"y":[{"k":"0123456789abcdef0123","v":[1,2,3]}],"z":"0123456789abcdef0123"}`},
		{`{"$refs":["0123456789abcdef0123",{"k":{"$ref":0},"v":[1,2,3]}],"x":{"$ref":1},"y":[{"$ref":1}],"z":{"$ref":0}}`,
			`{"x":{"k":"0123456789abcdef0123","v":[1,2,3]},"y":[{"k":"0123456789abcdef0123","v":[1,2,3]}],"z":"0123456789abcdef0123"}`},
		{`{"s":"quote \" and {\"$ref\":0} text","t":"quote \" and {\"$ref\":0} text"}`,
			`{"s":"quote \" and {\"$ref\":0} text","t":"quote \" and {\"$ref\":0} text"}`},
	} {
		got, err := expandJobRecord([]byte(c.stored))
		if err != nil || string(got) != c.want {
			t.Fatalf("%s -> %s (%v)", c.stored, got, err)
		}
	}
	for _, bad := range []string{`{"$refs":[],"a":{"$ref":0}}`, `{"$refs":[{"$ref":0}],"a":{"$ref":0}}`, `{"$refs":["x"],"a":{"$ref":}}`} {
		if _, err := expandJobRecord([]byte(bad)); err == nil {
			t.Fatal("accepted a broken reference", bad)
		}
	}
}
