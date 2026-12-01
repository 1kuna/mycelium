package myce

import "time"

// DeviceMemorySampling belongs to one exact attempt, not an aggregate learning
// row. Preserve measured variation and coverage alongside the existing growth
// forecast: a startup slope alone cannot describe the device-memory tail.
// Complete coverage allows one missed cycle and gates terminal peak learning.
type DeviceMemorySampling struct {
	Samples             int     `json:"samples"`
	Complete            bool    `json:"complete"`
	MinGB               float64 `json:"min_gb"`
	MaxGB               float64 `json:"max_gb"`
	cardMaxGB           float64
	LastGB              float64 `json:"last_gb"`
	MaxStepGB           float64 `json:"max_step_gb"`
	LastStepGB          float64 `json:"last_step_gb"`
	FirstAtSeconds      float64 `json:"first_at_seconds"`
	PeakAtSeconds       float64 `json:"peak_at_seconds"`
	ElapsedSeconds      float64 `json:"elapsed_seconds"`
	MaxIntervalSeconds  float64 `json:"max_interval_seconds"`
	CoverageError       string  `json:"coverage_error,omitempty"`
	MaxInventorySeconds float64 `json:"max_inventory_seconds,omitempty"`
	MaxDRMReadSeconds   float64 `json:"max_drm_read_seconds,omitempty"`
}

type deviceSampling struct {
	DeviceMemorySampling
	start, last time.Time
	jitter      time.Duration
	incomplete  bool
}

func (s *deviceSampling) fail(reason string) {
	s.incomplete = true
	if s.CoverageError == "" {
		s.CoverageError = reason
	}
}

func (s *deviceSampling) observe(at time.Time, gb float64, period time.Duration) {
	if s.Samples == 0 {
		s.MinGB = gb
		s.FirstAtSeconds = at.Sub(s.start).Seconds()
		if at.Before(s.start) || at.Sub(s.start) > 2*period+s.jitter {
			s.fail("startup sample gap")
		}
	} else {
		gap := at.Sub(s.last)
		s.MaxIntervalSeconds = max(s.MaxIntervalSeconds, gap.Seconds())
		if gap <= 0 || gap > 2*period+s.jitter {
			s.fail("inter-sample gap or unordered samples")
		}
		s.LastStepGB = gb - s.LastGB
		s.MaxStepGB = max(s.MaxStepGB, s.LastStepGB)
	}
	if s.Samples == 0 || gb > s.MaxGB {
		s.PeakAtSeconds = at.Sub(s.start).Seconds()
	}
	s.MinGB, s.MaxGB, s.LastGB = min(s.MinGB, gb), max(s.MaxGB, gb), gb
	s.last = at
	s.Samples++
}

func (s deviceSampling) finish(at time.Time, period time.Duration) *DeviceMemorySampling {
	if s.Samples == 0 && s.CoverageError == "" {
		return nil
	}
	s.ElapsedSeconds = at.Sub(s.start).Seconds()
	switch {
	case s.Samples < 2:
		s.fail("fewer than two usable samples")
	case s.ElapsedSeconds <= 0 || at.Before(s.last) || at.Sub(s.last) > 2*period+s.jitter:
		s.fail("terminal sample gap")
	}
	s.Complete = !s.incomplete
	return &s.DeviceMemorySampling
}
