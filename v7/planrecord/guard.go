package planrecord

import (
	"reflect"
	"time"

	"mycelium/v7/contract"
)

// Only fixed labels and strings built by the projection can cross the
// writer boundary, apart from live queue-generated job IDs. Pattern matches
// alone never make a value safe. All maps and nested strings are checked.
var fixedLabels = map[string]bool{
	"": true, "*": true, "present": true, "wheel": true, "other": true,
	"cpu": true, "ram": true, "card": true, "laptop": true,
	contract.IdleSeemedToFit: true, contract.IdleCores: true, contract.IdleDevice: true,
	contract.IdleRequirement: true, contract.IdleOtherGPU: true,
	contract.CapacityDisk: true, contract.CapacityMemory: true,
	contract.CapacityPin: true, contract.CapacityVariant: true,
}

func (p projector) remember(s string) string {
	p.made[s] = true
	return s
}

func (p projector) unapproved(v reflect.Value) (string, bool) {
	switch v.Kind() {
	case reflect.String:
		s := v.String()
		if p.made[s] || fixedLabels[s] {
			return "", false
		}
		if _, ok := contract.ReasonOwner(s); ok {
			return "", false
		}
		_, job := p.jobs[s]
		return "", !(job && p.rawJobs)
	case reflect.Pointer:
		if !v.IsNil() {
			return p.unapproved(v.Elem())
		}
	case reflect.Struct:
		t := v.Type()
		if t == reflect.TypeFor[time.Time]() {
			return "", false
		}
		for i := range v.NumField() {
			f := v.Field(i)
			if !f.CanInterface() {
				continue
			}
			if name, bad := p.unapproved(f); bad {
				if name == "" {
					name = t.Name() + "." + t.Field(i).Name
				}
				return name, true
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Len() > 0 && v.Type().Elem().Kind() == reflect.Uint8 {
			return "", true
		}
		for i := range v.Len() {
			if name, bad := p.unapproved(v.Index(i)); bad {
				return name, true
			}
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			if name, bad := p.unapproved(iter.Key()); bad {
				return name, true
			}
			if name, bad := p.unapproved(iter.Value()); bad {
				return name, true
			}
		}
	case reflect.Interface:
		return "", !v.IsNil()
	}
	return "", false
}
