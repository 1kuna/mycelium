package pour

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Different environments are set up at once while each has a core, a permit
// and disk. Jobs that need the same one share its build.
func TestEnvironmentsBuildBesideEachOther(t *testing.T) {
	m := box("a", 8, 64, "linux", gpu("cuda:0", "cuda", 24))
	m.Prewarm = true
	w := newWorld(m)
	for i, key := range []string{"one", "two", "two", "three"} {
		j := onGPU(work(fmt.Sprint("job-", i), time.Minute, 1, 2, "linux"), "cuda", 1)
		j.v.Variants[0].Environment = &contract.EnvironmentRecipe{Key: key, StagingEstimate: 4 * gb}
		w.submit(j)
	}
	for _, tc := range []struct {
		cores, permits float64
		want           []string
	}{{8, 8, []string{"one1", "three1", "two2"}}, {2, 8, []string{"one1", "two2"}}, {8, 1, []string{"one1"}}} {
		s := w.snapshot()
		s.Machines[0].Sample.FreeCPUs, s.Machines[0].SetupPermits = tc.cores, int(tc.permits)
		var got []string
		for _, b := range New().Plan(s).Builds["a"] {
			got = append(got, fmt.Sprint(b.Recipe.Key, len(b.Jobs)))
		}
		if slices.Sort(got); !slices.Equal(got, tc.want) {
			t.Errorf("%v cores and %v permits: builds %v, want %v", tc.cores, tc.permits, got, tc.want)
		}
	}
}
