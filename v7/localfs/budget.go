package localfs

import "math"

// WriteBudget allows for the payload rounded to an allocation unit and
// one unit of metadata for the file or directory being written.
func WriteBudget(bytes, unit uint64) uint64 {
	if unit == 0 {
		return bytes
	}
	padding := (unit - bytes%unit) % unit
	room := math.MaxUint64 - bytes
	padding = min(padding, room)
	return bytes + padding + min(unit, room-padding)
}
