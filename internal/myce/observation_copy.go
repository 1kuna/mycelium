package myce

import (
	"reflect"
	"sync"
	"time"
)

// Copy the JSON-owned, acyclic observation inputs in memory. The previous
// marshal/unmarshal copy formatted times, sorted map keys and encoded every
// payload while holding q.mu. Only copying mutable memory belongs in that
// critical section. Private/worker-only fields retain the old JSON boundary;
// queue-private diagnostic scalars are captured separately by the caller.
func copyObservation(in observationState) observationState {
	return copyObservationValue(reflect.ValueOf(in)).Interface().(observationState)
}

var observationTimeType = reflect.TypeFor[time.Time]()
var observationPlans sync.Map // reflect.Type -> observationCopyPlan; never queue data.

type observationCopyPlan struct {
	fields, values, clear []int
	private               bool
}

func observationHasReferences(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		return true
	case reflect.Array:
		return observationHasReferences(t.Elem())
	case reflect.Struct:
		if t == observationTimeType {
			return false
		}
		p := observationPlan(t)
		return p.private || len(p.fields) > 0 || len(p.clear) > 0
	}
	return false
}

func observationPlan(t reflect.Type) observationCopyPlan {
	if plan, ok := observationPlans.Load(t); ok {
		return plan.(observationCopyPlan)
	}
	var p observationCopyPlan
	for i := range t.NumField() {
		field := t.Field(i)
		if field.PkgPath != "" {
			p.private = true
			continue
		}
		if field.Tag.Get("json") == "-" {
			p.clear = append(p.clear, i)
			continue
		}
		if observationHasReferences(field.Type) {
			p.fields = append(p.fields, i)
		} else {
			p.values = append(p.values, i)
		}
	}
	stored, _ := observationPlans.LoadOrStore(t, p)
	return stored.(observationCopyPlan)
}

func copyObservationValue(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(copyObservationValue(v.Elem()))
		return out
	case reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.New(v.Type()).Elem()
		out.Set(copyObservationValue(v.Elem()))
		return out
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		iter := v.MapRange()
		for iter.Next() {
			out.SetMapIndex(iter.Key(), copyObservationValue(iter.Value()))
		}
		return out
	case reflect.Slice:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		// Scalar slices (including payload bytes and IDs) need only a copy.
		if !observationHasReferences(v.Type().Elem()) {
			reflect.Copy(out, v)
			return out
		}
		for i := range v.Len() {
			out.Index(i).Set(copyObservationValue(v.Index(i)))
		}
		return out
	case reflect.Struct:
		if !observationHasReferences(v.Type()) {
			return v
		}
		p := observationPlan(v.Type())
		out := reflect.New(v.Type()).Elem()
		if p.private {
			for _, i := range p.values {
				out.Field(i).Set(v.Field(i))
			}
		} else {
			out.Set(v)
			for _, i := range p.clear {
				out.Field(i).SetZero()
			}
		}
		for _, i := range p.fields {
			out.Field(i).Set(copyObservationValue(v.Field(i)))
		}
		return out
	case reflect.Array:
		if !observationHasReferences(v.Type().Elem()) {
			return v
		}
		out := reflect.New(v.Type()).Elem()
		for i := range v.Len() {
			out.Index(i).Set(copyObservationValue(v.Index(i)))
		}
		return out
	default:
		return v
	}
}
