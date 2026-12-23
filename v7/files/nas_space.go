package files

import (
	"fmt"
	"sync"

	"mycelium/v7/contract"
)

// nasSpace accounts for writes competing for the cold volume's headroom.
type nasSpace struct {
	mu       sync.Mutex
	reserved uint64
	released uint64 // changes whenever a reservation ends
}

type nasFloorError struct {
	space    contract.VolumeFloor
	required uint64
}

func (e *nasFloorError) Error() string {
	return fmt.Sprintf("NAS space hold (%d free bytes, %d floor bytes)", e.space.FreeBytes, e.space.FloorBytes)
}

func (e *nasFloorError) atFloor() bool { return e.space.FreeBytes <= e.space.FloorBytes }

func (e *nasFloorError) Unwrap() error { return ErrNoRoom }

// reserve accounts for outstanding writes until their reservation ends.
// If a reservation ended during the free-space sample, take a fresh sample
// before admitting another write. Other NAS clients can still consume space.
func (s *nasSpace) reserve(size, floor uint64, disk func() (uint64, uint64, error)) (func(), error) {
	for {
		s.mu.Lock()
		released := s.released
		s.mu.Unlock()

		free, total, err := disk()
		if err != nil {
			return nil, err
		}
		need := floor
		if need == 0 {
			need = Floor(total)
		}
		s.mu.Lock()
		if s.released != released {
			s.mu.Unlock()
			continue
		}
		if free < need || s.reserved > free-need || size > free-need-s.reserved {
			s.mu.Unlock()
			return nil, &nasFloorError{space: contract.VolumeFloor{FreeBytes: free, FloorBytes: need}, required: size}
		}
		s.reserved += size
		s.mu.Unlock()
		return func() {
			s.mu.Lock()
			s.reserved -= size
			s.released++
			s.mu.Unlock()
		}, nil
	}
}
