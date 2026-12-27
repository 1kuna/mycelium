//go:build linux || darwin

package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// busy runs on Linux, in the same private namespaces as cuts. Only the
// generated files are evicted from cache. No machine-wide drop_caches.
func busy(fs *flag.FlagSet, args []string) error {
	root, db := fs.String("root", "", ""), fs.String("db", "", "")
	rate := fs.String("rate", "", "throttle a returning member's link, e.g. 20mbit")
	disk := fs.Bool("disk", false, "write 7 GB alongside each takeover")
	measure := fs.Duration("measure", 20*time.Second, "measure follower writes under load before each fault")
	faults := fs.String("faults", "kill,move,restart,freeze", "")
	fs.Parse(args)
	isolate()
	c := newCluster(*root, 3, "0.2ms")
	c.lossy = os.Getenv("LAB_SLOW_DISK") != ""
	if *rate != "" {
		c.trailing = "16"
	}
	must(sh("mkdir -p %[1]s/d0/queue && cp %[2]s %[1]s/d0/queue/queue.db", *root, *db))
	c.start()
	defer c.stop()
	l := newLoad(c.addresses())
	l.workers, l.every, l.submits, l.timeout = 40, time.Second, 200*time.Millisecond, time.Second
	l.run()
	defer func() { close(l.stop); l.wg.Wait() }()
	wrong := func() int { l.mu.Lock(); defer l.mu.Unlock(); return len(l.wrong) }
	time.Sleep(15 * time.Second)
	if *rate != "" {
		a := c.m[2]
		a.cut()
		must(sh("tc qdisc replace dev v%d root netem rate %s limit 1000", a.i, *rate))
		time.Sleep(15 * time.Second)
		before := c.leader().state()
		a.power()
		for start := time.Now(); ; time.Sleep(time.Second) {
			s, lead := a.state(), c.leader().state()
			log.Printf("return %s applied %d of %d, %d new entries", time.Since(start).Round(time.Second), s.Applied, lead.Last, lead.Last-before.Last)
			if s.Applied >= before.Last && s.Applied+16 >= lead.Last && lead.Last > before.Last {
				break
			}
			if time.Since(start) > 90*time.Second {
				return fmt.Errorf("member did not catch up")
			}
		}
	} else {
		for _, fault := range strings.Split(*faults, ",") {
			if !c.whole() {
				return fmt.Errorf("not all members vote")
			}
			// Let the normal move back home finish before measuring the next
			// fault. It can fall in the middle of a long preparation.
			old := c.m[0]
			for start := time.Now(); c.leader() != old; time.Sleep(time.Second) {
				if time.Since(start) > 3*time.Minute {
					return fmt.Errorf("did not return home before %s", fault)
				}
			}
			for _, m := range c.m {
				if m == old {
					continue
				}
				start := time.Now()
				for m.state().Report.Preparation != "ready" {
					if time.Since(start) > 3*time.Minute {
						return fmt.Errorf("%s not prepared", m.name())
					}
					time.Sleep(time.Second)
				}
			}
			begin := time.Now()
			first := map[*machine]nodeState{}
			for _, m := range c.m {
				first[m] = m.state()
			}
			time.Sleep(*measure)
			for _, m := range c.m {
				now, was := m.state(), first[m]
				if m == old {
					if now.Term != was.Term || now.State != "Leader" {
						return fmt.Errorf("leader changed before fault %s", fault)
					}
					log.Printf("shipped %.1f entries/s", float64(now.Entries-was.Entries)/time.Since(begin).Seconds())
					continue
				}
				if now.Report.PreparedBytes < was.Report.PreparedBytes {
					return fmt.Errorf("member restarted before %s", fault)
				}
				log.Printf("%s prepared %d bytes, refresh %.1f MB/h", m.name(), now.Report.PreparedBytes, float64(now.Report.PreparedBytes-was.Report.PreparedBytes)/1e6/time.Since(begin).Hours())
			}
			var writer *exec.Cmd
			if *disk {
				must(sh(`python3 -c 'import os,glob
for path in glob.glob("%s/d*/queue/*/*db")+glob.glob("%s/d*/queue/*/run-*/queue.db"):
 mode=os.stat(path).st_mode & 0o777
 if mode==0: os.chmod(path,0o400)
 try:
  with open(path,"rb") as f:
   os.fsync(f.fileno())
   os.posix_fadvise(f.fileno(),0,0,os.POSIX_FADV_DONTNEED)
 finally:
  if mode==0: os.chmod(path,mode)'`, *root, *root))
				writer = exec.Command("dd", "if=/dev/zero", "of="+filepath.Join(*root, "busy"), "bs=1000000", "count=7000", "conv=fdatasync")
				writer.Stderr = os.Stderr
				must(writer.Start())
			}
			log.Printf("%s %s", fault, old.name())
			l.reset()
			switch fault {
			case "kill":
				old.cut()
			case "restart":
				must(old.node.Process.Signal(syscall.SIGTERM))
			case "move":
				log.Print(get("http://" + old.http() + "/lab/move"))
			case "freeze":
				must(old.node.Process.Signal(syscall.SIGSTOP))
				time.Sleep(10 * time.Second)
				must(old.node.Process.Signal(syscall.SIGCONT))
			default:
				return fmt.Errorf("unknown fault %s", fault)
			}
			c.serving()
			if fault == "kill" {
				old.power()
			}
			if writer != nil {
				must(writer.Wait())
				must(os.Remove(filepath.Join(*root, "busy")))
			}
			time.Sleep(5 * time.Second)
			jobs, results := l.check()
			log.Printf("%s %s -> %s pause %s confirmed %d results %d wrong %d", fault, old.name(), c.leader().name(), l.pause(), jobs, results, wrong())
		}
	}
	jobs, results := l.check()
	won, err := led(c.logs())
	log.Printf("%d terms, %d jobs, %d results wrong %d", won, jobs, results, wrong())
	if wrong() != 0 {
		return fmt.Errorf("wrong confirmations, see log")
	}
	return err
}
