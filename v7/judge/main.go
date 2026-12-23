package main

import (
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

func main() {
	week := flag.String("week", "", "recorded week (json.gz), kept outside the repository")
	fleet := flag.String("fleet", "", "machines for the week (json)")
	world := flag.String("world", "", "a random world instead: laptop, odd, one, two, three, five, attach, leave, churn, join")
	seed := flag.Uint64("seed", 1, "seed for a random world")
	on := flag.String("forms", "", "muscles switched on: unpin,share,sharexpu,anycpu,guest,anygpu,move,pause; proven spares rebuilt forms their trials")
	slow := flag.String("slow", "anygpu=2,guest=1.3,anycpu=1", "each muscle's run time against the job's own form; xpu>cuda=0.93 sets one pair of GPUs")
	cold := flag.String("cold", "anygpu=60,guest=55,anycpu=55", "each muscle's one-off seconds")
	unport := flag.Float64("unportable", 0, "share of GPU work whose rebuilt form never gives the right answer")
	clair := flag.Bool("best", false, "schedule with full knowledge instead of the planner, and print the best of several orders")
	speed := flag.Float64("load", 1, "how much faster the work arrives")
	out := flag.String("json", "", "also write the score here")
	trace := flag.Float64("trace", -1, "print the queue as the planner saw it at this hour")
	jitter := flag.Uint64("jitter", 0, "nudge every arrival by up to a minute and every run time by a few percent, from this seed: how much of a total is luck")
	checkins := flag.Bool("checkins", false, "workers hear of grants, and report, only when they check in; always so in the world join")
	bare := flag.Bool("bare", false, "give the planner only the readings workers send today")
	fresh := flag.Bool("fresh", false, "nothing in the world join has run before")
	stops := flag.Bool("stops", false, "print every stop")
	flag.Parse()
	var w *World
	if *week != "" {
		w = readWeek(*week, *fleet)
	} else {
		w = random(*world, *seed)
	}
	w.Bare, w.Known = *bare, w.Known && !*fresh
	w.Stops, w.Checkins = *stops, w.Checkins || *checkins
	set := map[string]bool{}
	for _, f := range strings.Split(*on, ",") {
		set[f] = true
	}
	w.On, w.Unportable = set, *unport
	nudge := rand.New(rand.NewPCG(*jitter, 3))
	for _, j := range w.Jobs {
		j.At /= *speed
		if *jitter > 0 {
			j.At += 60 * nudge.Float64()
			j.Run *= math.Exp(.03 * nudge.NormFloat64())
		}
		forms(j, set, pairs(*slow), pairs(*cold))
		for i := range j.Forms {
			j.Forms[i].Check = j.Forms[i].Check && !set["proven"]
		}
	}
	if *trace >= 0 {
		w.Trace = func(now float64, s contract.Snapshot, p contract.Plan) {
			if now < *trace*3600 {
				return
			}
			w.Trace = nil
			for _, m := range s.Machines {
				fmt.Println(m.ID, "free cpu", m.Sample.FreeCPUs, "pools", m.Sample.Pools)
				for _, a := range m.Running {
					fmt.Println("   runs", a.Ref.Job, a.Class, a.Cores, a.Devices, a.Whole, a.Expected, "launching", a.Launching, "stopping", a.Stopping)
				}
			}
			for _, j := range s.Jobs {
				if j.Running == nil {
					fmt.Println("waits", j.ID, j.Class, j.Priority, j.Allowed, "cores", j.Variants[0].CPUCores, j.Variants[0].Target.Platform, j.Variants[0].Exclusive, "queued", s.Now.Sub(j.Queued), p.Reasons[j.ID].Code, p.Reasons[j.ID].Machine, p.Reasons[j.ID].Detail)
					for k, e := range j.Estimates {
						fmt.Println("     ", k.Machine, e.Duration, "ram", e.PeakHost>>20, e.HostSource, "card", e.PeakCard>>20, e.CardSource, "cores", e.Cores)
					}
				}
			}
			for _, f := range p.Fences {
				fmt.Println("fence", f.Machine, f.Pool, f.Bytes>>20, f.Cores, f.Head, f.Until.Sub(s.Now))
			}
		}
	}
	var c *Score
	if *clair {
		for k := 1; k <= 5; k++ {
			if x := Run(w, k); c == nil || x.Wait+100*float64(x.Stuck) < c.Wait+100*float64(c.Stuck) {
				c = x
			}
		}
	} else {
		c = Run(w, 0)
	}
	fmt.Printf("%s%s forms=%q best=%v bound %.2f h\n%s", w.Name, *world, *on, *clair, Bound(w)/3600, c)
	if *out != "" {
		b, _ := json.Marshal(c)
		if err := os.WriteFile(*out, b, 0o600); err != nil {
			panic(err)
		}
	}
}

func pairs(s string) map[string]float64 {
	m := map[string]float64{}
	for _, p := range strings.Split(s, ",") {
		k, v, _ := strings.Cut(p, "=")
		m[k], _ = strconv.ParseFloat(v, 64)
	}
	return m
}

func readWeek(path, fleet string) *World {
	w := &World{Name: "week", ShareSlow: 0.5, Rate: 45, Loss: 75}
	must := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	b, err := os.ReadFile(fleet)
	must(err)
	must(json.Unmarshal(b, w))
	f, err := os.Open(path)
	must(err)
	z, err := gzip.NewReader(f)
	must(err)
	var in struct {
		Span       float64
		PinProject string
		Jobs       []*Job
	}
	must(json.NewDecoder(z).Decode(&in))
	w.Span, w.Pinned, w.Jobs = in.Span, in.PinProject, in.Jobs
	return w
}

// random draws a fleet and a pile nobody tuned for. Submitters say sizes
// for a third of the work and are often wrong, as real ones are.
func random(name string, seed uint64) *World {
	r := rand.New(rand.NewPCG(seed, 7))
	w := &World{Name: "", ShareSlow: 0.5, Rate: 45, Loss: 75}
	odd := func(i int) Machine {
		m := Machine{ID: fmt.Sprintf("m%02d", i), OS: "linux", Arch: "amd64", Cores: 2 << r.IntN(5), Speed: 0.4 + 1.2*r.Float64()}
		m.Ram = float64(m.Cores) * float64(int(1)<<r.IntN(3))
		m.Ram = max(4, m.Ram)
		switch r.IntN(5) {
		case 0:
			m.OS, m.Arch, m.Platform, m.Cards = "darwin", "arm64", "metal", 1
		case 1:
			m.Platform, m.Cards, m.CardRam = "cuda", 1+r.IntN(2), float64(int(8)<<r.IntN(3))
		case 2:
			m.Platform, m.Cards, m.CardRam = "xpu", 1, 16
		case 3:
			m.Arch = "arm64"
		}
		m.OwnRam = m.Ram * (0.1 + 0.3*r.Float64())
		m.PeakRam = m.OwnRam
		return m
	}
	laptop := Machine{ID: "m00", OS: "darwin", Arch: "arm64", Cores: 8, Ram: 16, OwnRam: 6, PeakRam: 7, OwnCpu: 1, Platform: "metal", Cards: 1, Speed: 1}
	if name == "join" {
		return joinWorld()
	}
	n := map[string]int{"laptop": 1, "one": 1, "two": 2, "three": 3, "five": 5, "attach": 3, "leave": 3, "churn": 8, "odd": 10}[name]
	if n == 0 {
		panic("unknown world " + name)
	}
	if name == "laptop" {
		w.Machines = []Machine{laptop}
	} else {
		fixed := Machine{ID: "m00", OS: "linux", Arch: "amd64", Cores: 16, Ram: 64, OwnRam: 6, PeakRam: 6, Platform: "cuda", Cards: 1, CardRam: 24, Speed: 1}
		w.Machines = []Machine{fixed}
		for i := 1; i < n; i++ {
			w.Machines = append(w.Machines, odd(i))
		}
	}
	jobs := 400
	if name == "laptop" {
		jobs = 120
	}
	switch name {
	case "attach":
		w.Machines[2].Join = 3 * 3600
	case "leave":
		w.Machines[2].Leave = 3 * 3600
	case "churn":
		for i := range w.Machines[1:] {
			m := &w.Machines[i+1]
			switch i % 4 {
			case 0:
				m.Join = 3600 * (1 + 4*r.Float64())
			case 1:
				m.Leave = 3600 * (1 + 4*r.Float64())
			case 2:
				m.Die = 3600 * (1 + 4*r.Float64())
			}
		}
	}
	log := func(mid, spread float64) float64 { return mid * math.Exp(spread*r.NormFloat64()) }
	kinds := 24
	type kind struct {
		run, ram, card, cpu float64
		target              [3]string
	}
	var ks []kind
	for range kinds {
		k := kind{run: log(400, 1.4), ram: min(20, log(1.5, 1)), cpu: min(12, log(1.8, .8)), target: [3]string{"", "", "cpu"}}
		m := w.Machines[r.IntN(len(w.Machines))]
		switch {
		case r.IntN(4) == 0 && w.Machines[0].Platform != "":
			g := w.Machines[0]
			if m.Platform != "" && m.Join == 0 && m.Leave == 0 && m.Die == 0 {
				g = m
			}
			k.target = [3]string{g.OS, g.Arch, g.Platform}
			k.card = min(max(4, g.CardRam)*.9, log(5, .7))
		case r.IntN(3) == 0:
			k.target = [3]string{w.Machines[0].OS, w.Machines[0].Arch, "cpu"}
		}
		if w.Machines[0].ID == "m00" && len(w.Machines) == 1 {
			m := w.Machines[0]
			k.ram, k.card = min(k.ram, (m.Ram-m.OwnRam)*.4), min(k.card, m.Ram*.1)
			k.cpu = min(k.cpu, float64(w.Machines[0].Cores)/2)
		}
		ks = append(ks, k)
	}
	for i := range jobs {
		k := r.IntN(kinds)
		x := ks[k]
		j := &Job{Project: fmt.Sprintf("p%d", k%5), Class: "experiment", Priority: "normal", Targets: [][3]string{x.target},
			Work: fmt.Sprintf("w%d", k), MemWork: fmt.Sprintf("m%d-%d", k, r.IntN(6)), EnvKey: fmt.Sprintf("e%d", k%9), Outcome: "succeeded",
			Run: x.run * math.Exp(.3*r.NormFloat64()), Ram: x.ram * math.Exp(.1*r.NormFloat64()), Card: x.card, Cpu: x.cpu, Setup: 2 + 6*r.Float64(), Staged: .2 * r.Float64()}
		if x.target[2] != "cpu" && w.Machines[0].CardRam == 0 {
			j.Ram += j.Card
		}
		if r.IntN(3) == 0 {
			j.Cores, j.Mem = math.Ceil(j.Cpu*log(1.5, .5)), max(j.Ram, j.Card)*log(2.5, .7)
			j.Mem = min(j.Mem, 14)
			j.Cores = min(j.Cores, 8)
		}
		if i >= jobs/2 { // half at once, the rest through the first six hours
			j.At = r.Float64() * 6 * 3600
		}
		switch r.IntN(20) {
		case 0:
			j.Class = "production"
		case 1, 2, 3:
			j.Priority, j.Preemptible = "low", true
		case 4:
			j.Resumable = true
		}
		if x.target[2] != "cpu" && r.IntN(3) == 0 {
			j.Whole = true
		}
		w.Jobs = append(w.Jobs, j)
	}
	return w
}
