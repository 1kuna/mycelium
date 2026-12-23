package learn

import (
	"math"

	"mycelium/v7/contract"
)

const gib = 1 << 30

// resources is a contract.Pressure as a vector: cores, disk, device.
type resources [3]float64

func (r resources) pressure() contract.Pressure {
	return contract.Pressure{Cores: r[0], Disk: r[1], Device: r[2]}
}

// usual is what one work's runs on one machine typically looked like: how
// long they took and what ran beside them.
type usual struct {
	W   float64   `json:"w"`
	Log float64   `json:"log"` // mean log seconds
	X   resources `json:"x"`
}

func (u *usual) pressure() contract.Pressure { return u.X.pressure() }

// slowdown pools one machine's runs into what each unit of pressure costs.
// Runs are compared only with the same work's usual run, so long and short
// work can teach the same machine. It keeps sums, not runs.
type slowdown struct {
	Fingerprint string       `json:"fingerprint"`
	N           float64      `json:"n"` // comparisons
	XX          [3]resources `json:"xx"`
	XY          resources    `json:"xy"`
	YY          float64      `json:"yy"`
	Range       resources    `json:"range"` // the largest change compared
}

func (s *State) observeSlowdown(r *route, o *contract.Observation) {
	if o.Beside == nil {
		return
	}
	x := resources{o.Beside.Cores, o.Beside.DiskBytesPerSecond / gib}
	if o.DeviceOverlap != nil {
		x[2] = float64(*o.DeviceOverlap) / float64(o.Run)
	}
	y := math.Log(o.Run.Seconds())
	if r.Beside == nil {
		r.Beside = &usual{W: 1, Log: y, X: x}
		return
	}
	u := r.Beside
	prior := u.W * decay
	u.W = prior + 1
	c := s.Slowdown[o.Machine]
	if c.Fingerprint != o.Fingerprint {
		c = slowdown{Fingerprint: o.Fingerprint}
	}
	dy, w := y-u.Log, prior/u.W
	var dx resources
	for i := range x {
		dx[i] = x[i] - u.X[i]
		u.X[i] += dx[i] / u.W
		c.Range[i] = max(c.Range[i], math.Abs(dx[i]))
	}
	u.Log += dy / u.W
	for i := range dx {
		for k := range dx {
			c.XX[i][k] += w * dx[i] * dx[k]
		}
		c.XY[i] += w * dx[i] * dy
	}
	c.YY += w * dy * dy
	c.N++
	s.Slowdown[o.Machine] = c
}

// supported fits the cost of each resource together, so load that comes
// with other load isn't blamed twice. It reports each cost less its
// standard error: an effect the runs don't establish is zero. Work never
// speeds up from pressure, so a negative cost is noise and leaves the fit.
func (c slowdown) supported() contract.Pressure {
	use := []int{}
	for i := range c.XX {
		if c.XX[i][i] > 0 {
			use = append(use, i)
		}
	}
	for len(use) > 0 && c.N > float64(len(use)) {
		inv, ok := c.inverse(use)
		if !ok {
			return contract.Pressure{}
		}
		var cost resources
		left := c.YY
		for i, a := range use {
			for k, b := range use {
				cost[a] += inv[i][k] * c.XY[b]
			}
			left -= cost[a] * c.XY[a]
		}
		positive := []int{}
		for _, a := range use {
			if cost[a] > 0 {
				positive = append(positive, a)
			}
		}
		if len(positive) < len(use) {
			use = positive
			continue
		}
		variance := max(0, left) / (c.N - float64(len(use)))
		for i, a := range use {
			cost[a] = max(0, cost[a]-math.Sqrt(variance*inv[i][i]))
		}
		return cost.pressure()
	}
	return contract.Pressure{}
}

// inverse inverts XX over the resources in use. Resources that only ever
// moved together can't be told apart, and it reports false.
func (c slowdown) inverse(use []int) ([][]float64, bool) {
	n := len(use)
	m := make([][]float64, n)
	for i, a := range use {
		m[i] = make([]float64, 2*n)
		for k, b := range use {
			// Scaled to a unit diagonal, so the units don't matter.
			m[i][k] = c.XX[a][b] / math.Sqrt(c.XX[a][a]*c.XX[b][b])
		}
		m[i][n+i] = 1
	}
	for i := range n {
		// Positive definite with a unit diagonal: no pivoting needed.
		if m[i][i] < 1e-9 {
			return nil, false
		}
		for k := range n {
			if k == i {
				continue
			}
			f := m[k][i] / m[i][i]
			for j := range m[k] {
				m[k][j] -= f * m[i][j]
			}
		}
	}
	out := make([][]float64, n)
	for i, a := range use {
		out[i] = make([]float64, n)
		for k, b := range use {
			out[i][k] = m[i][n+k] / m[i][i] / math.Sqrt(c.XX[a][a]*c.XX[b][b])
		}
	}
	return out, true
}
