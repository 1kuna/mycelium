# Two Macs on one cable

Design for [#69](https://github.com/1kuna/mycelium/issues/69): join an M5 Pro Mac mini and an M5 Max
Mac Studio with a Thunderbolt 5 cable and get more out of the two than out of either. Nothing here is
built into the queue or the workers yet. The parts that need no cable are in
[examples/linked-macs](../examples/linked-macs/README.md), with every measurement and how to repeat it.

| Step | Build it? | Why |
|---|---|---|
| 1. Files over the cable | **Yes** | Small. The transfer code already falls back when a way is lost; only the list of addresses is missing |
| 2. One job in parts on both | **Yes, it exists** | Pieces already go wherever they finish soonest. Two busy M4 Macs gave half of their added speed, because few pieces ran at once |
| 3. One model on both | **Not for speed with the models we serve. Yes for one too big for the Studio** | Worked out from published speeds: a split gains nothing on small or sparse models, and 1.2 to 1.6 times on large dense ones, when writing only |

For many requests to a model that fits on each Mac, a copy on each is better than one split copy: about
1.5 times the Studio's total, with no cable, no waiting for each other and nothing new to build.

## What the cable is

| | Published | Consequence |
|---|---|---|
| Ordinary networking over it | [64 Gbit/s, 8 GB/s](https://www.geeky-gadgets.com/thunderbolt-5-performance-speed-test/) between an M4 Max and a Thunderbolt 5 mini | Faster than our code moves a file today (step 1) |
| Direct memory, one cable | [20 Gbit/s one way, 10.7 Gbit/s for a sum over both](https://arxiv.org/abs/2609.18066) with Apple's MLX code of early 2026 | A quarter of the cable's rating. Newer pairs fit about 26 Gbit/s |
| Direct memory, small message | 21 µs, against 211 µs on 10-gigabit Ethernet (same paper) | A split model waits for two of these a layer. The hand-over between processor and GPU can make each one longer |
| An M5 Max's own memory | 614 GB/s | The halves must talk little |

[#69](https://github.com/1kuna/mycelium/issues/69) gave 6 to 10 GB/s for the cable. That is right for files
and two to four times too high for a split model.

## Step 1: files over the cable

**What a machine reports.** Today the queue knows one address for each machine, the one its report came from
(`Store.serveHoldings`), so files go over the network even with a cable in. The change:

- `PeerEndpoint` gains `Addresses`: every address of the machine's own interfaces. No cable needs detecting.
- `index.Holders` lists the holder once for each address.
- The fetcher already asks every listed way at once and takes the first that answers with the right
  certificate and the right bytes (`transfer.nearest`). An address on somebody else's network either
  doesn't answer or fails the certificate, so a wrong guess costs one refused connection.
- First to answer is not always fastest, so the fetcher remembers bytes a second for each address and goes to the
  fastest it has measured, asking again when that one fails. That is the measured speed, from real files. There
  is no benchmark and no setting.
- The worker reports those rates by the other machine's name. `learn` keeps one rate for each machine today
  (`FetchRate`) and would keep one for each pair, so that a piece goes to the Mac beside its files.

`files follow` finds its donor the same way (`Body.URL`, one address) and needs the same list.

**When the cable is pulled.** A download continues from the byte it reached over the next way. That is today's
code: `TestTwoWaysToOneMachine` in [linked_test.go.txt](../examples/linked-macs/linked_test.go.txt) lists one machine at two addresses and cuts the
quicker one half way through 64 MB. The other carried the remaining 32 MB, three times out of three.

**What limits it is our code, not the cable.** One file moved at about 700 MB/s with both ends on one busy M4, eight times
in twelve, and at about 290 to 550 the other four. The cable carries ten times that. That is still well above Wi-Fi. Getting more out of the cable needs work on
how a file is received: it is written, forced to disk, then read again to check it, one step after another.

**What we must write:** the address list, the remembered rates and the rate for each pair. Then receiving faster. macOS makes the
Thunderbolt network by itself, with no Recovery step.

## Step 2: one job in parts

This is a job with [pieces](jobs.md#plain-command-pieces). The planner already prices each waiting piece on each
machine by how long earlier pieces took there, which is a split by measured speed. Nothing about a cable matters to it
beyond the file rate above. Results still go to the queue's file store over the network.

One ordinary command that starts many Linux programs can spread by itself (a separate prototype). A Mac
program can't: macOS has no way to run its child process on another Mac. For Mac work the submitter must name the parts.

**Measured on December 24**, on two M4 Mac minis (10 cores each) over Wi-Fi with no cable, using 40 equal parts of pure computing
([parts.py](../examples/linked-macs/parts.py)). Both Macs were busy with other projects' work throughout, so these are times on a busy
fleet, not what the Macs can do.

| Run | Time for the 40 parts |
|---|---|
| All on the first Mac, one process on every core | 164 s |
| All on the second Mac, the same | 171 s |
| Both, if their speeds simply added | 84 s (worked out) |
| Both, as 40 pieces in the queue | **160 s** from submitting to the last result |

So the queue got about half of the added speed. An earlier run took 317 s, but it shared the first Mac with the 164 s run above.
All 40 answers matched. One Mac took 29 pieces and the other 9, by what each had free, and nobody had to set that. The last 2 went to a
third Mac, which flatters the 160 s slightly.

What stops it being closer:

1. **Few pieces run at once: 4 on average, on 20 cores.** This is most of it. The queue gives pieces only the cores
   that other work leaves idle, while the single process pushed in on all ten. On quiet Macs this should mostly go away, but we haven't measured that.
2. **About 8 s around each 17 s piece**, for handing it out, starting it and taking the result. Longer pieces make that small.
3. **Low priority hardly runs on a busy Mac.** At that priority our jobs waited more than 80 minutes behind other work, so everything here
   ran at normal priority.

A cable changes none of the three. It helps only when pieces carry large files.

## Step 3: one model on both

### How a job asks

`needs.gpu.shardable: true` already means "this command can split across cards". One more value says across
computers too:

```yaml
needs: {platform: metal, memory_gb: 75, gpu: {shardable: linked}}
```

The command runs once on each Mac and finds:

| Variable | Holds |
|---|---|
| `MYCE_RANK`, `MYCE_RANKS` | Which one it is, of how many |
| `MYCE_LINK_SPEEDS` | Measured speed of each, such as `1,0.5` |
| `MLX_RANK`, `MLX_JACCL_COORDINATOR`, `MLX_IBV_DEVICES`, or `MLX_HOSTFILE` | What MLX reads to connect, by direct memory or by ordinary networking |

`mlx.launch` would use ssh from one Mac to the other to do this. A worker on each Mac sets the variables itself, so
no job gets a login.

### Both or neither

1. **Placing.** The planner offers a route made of two machines that report each other on a cable. It counts as room only when
   both have room. All starts of a plan are already granted in one transaction, so both grants exist or neither does.
2. **Before the start.** A grant can still be withdrawn at a worker's check-in when room has gone. The two carry the
   same pair ID, and withdrawing one withdraws the other.
3. **Starting.** Both prepare files and environment and say so. The queue then tells both to go. If one isn't ready
   in time, both go back.
4. **Finishing.** The result comes from rank 0, once both have exited well. One job, one result, as now.
5. **Making room.** Stopping one half for more important work stops both, and the price of that is both halves.

### Losing one

| What happens | What the job sees | What Mycelium does |
|---|---|---|
| Cable pulled | Its sum never returns. By direct memory nothing says so (we couldn't test this) | Each worker sees the cable go and ends its half. The job is placed again, on one Mac if it fits there. It isn't counted as the job's failure |
| One process dies | The same | Its worker reports the end; the queue ends the other half |
| One Mac dies | The same | The living worker sees the cable go and ends its half at once. The queue starts the job again only when the lost half is known to be over, under the same rule as every lost machine |
| Mac sleeps or macOS freezes the worker | The same | As a lost Mac |

Nothing accepted is lost, because nothing is accepted before both halves end. A model server loses the answers it was writing, and the
caller sends them again. A training job goes back to its last save, and a save must be complete on rank 0.

On December 24 this happened by accident, over Wi-Fi with ordinary networking. The GPU of one Mac waited for a sum, macOS ended that
program ("GPU Timeout"), and MLX told the other half that its connection was lost, so it ended too. Two things follow. A half
whose partner stalls for a few seconds can be killed, so a pair can't ride out a pause. And the workers must end both halves
themselves, since direct memory may not give the second message.

### Splitting by speed

[split.py](../examples/linked-macs/split.py) cuts a model by the two speeds with **released** MLX, in about 100 lines. Attention
heads can only be cut in groups (4 or 8 in most models), so they are cut roughly and the feed-forward part makes up
the difference. Speeds come from what `learn` holds for that work on each chip, or from a few seconds of timing at
the start when there is nothing yet.

The two patches in #69 are not open any more. Both were
[closed unmerged on December 5](https://github.com/ml-explore/mlx/pull/4465): the MLX maintainers don't want to test
uneven setups. They also spread a remainder evenly; neither takes a speed. Slicing the weights ourselves avoids carrying
a patched MLX. With both patches applied and given shares by speed, they produce the same answers as split.py to the last digit.

### What to use and what to write

| | Gives | Lacks |
|---|---|---|
| Ordinary job running [exo](https://github.com/exo-explore/exo) | Finds the cable, places by memory, serves an API | Splits every layer equally, and whole layers by free memory, never by speed. Runs its own cluster and takes memory Mycelium doesn't know of |
| Ordinary job running [mlx-serve](https://github.com/ddalcu/mlx-serve/pull/1784) `--dist` | Splits Qwen4-35B-A3B on a pair; ends cleanly when the other Mac goes | Equal halves of each expert. On two M5 Max: 97 tokens/s against 96 alone |
| MLX with its direct-memory backend (JACCL) | The sums, over one or more cables, set up from three variables | Any idea of unequal computers |

**Does wrapping one of these give most of step 3?** It gives capacity: a model too big for one Mac runs. It gives almost no speed on
this pair, because equal halves make the Studio wait: every model below writes between 0.88 and 1.07 times as fast as the 40-core
Studio alone. We'd write the pair in the planner, the shared start and end, and the split. We'd use MLX's sums.

### Does it work?

**Measured** on M4 Mac minis, with [every number and what ran beside it](../examples/linked-macs/README.md#measured-on-december-24):

- **The answers are right.** Cut 5 to 3 or 3 to 1, a dense and an experts model score every word as the whole model does, to within
  0.006% of the spread when rounding is taken away. In normal use rounding can change a near-tie, as it does with mlx-lm's own split.
- **The work divides.** Half of a dense model reads in 54% of the time and writes in 57%. What doesn't divide is about 0.1 ms a layer when writing,
  and 0.2 ms with experts, which would be most of a fast model's time on an M5 Max.
- **It works between two Macs, and Wi-Fi is hopeless for it.** The same 5 to 3 split across both gave the same answers, 24 of 24
  words, at 5.8 seconds a token: about a tenth of a second for each of 56 sums. A cable's published 21 µs is thousands of times less.
  This shows the splitting works, not how fast a cable would be.
- **The GPU must not wait on a slow link.** The first try over Wi-Fi was ended by macOS because GPU work took too long. It worked
  once the program waited outside the GPU. By direct memory the waits are short, but a stalled partner would do the same.

### What the pair would gain

**Everything in this table is worked out, not measured.** [predict.py](../examples/linked-macs/predict.py) takes published speeds of each
Mac alone and of the cable, and what we measured on an M4: a small part of a layer still has a fixed cost, about 0.1 ms in a dense model
and 0.2 ms in one with experts. For four pairs that others have measured it lands within 13%, and within 5% when writing on
three of them. Each figure is the pair against the M5 Max alone, for the 40-core and then the 32-core GPU.

| Model | Reading the prompt | Writing, split by speed | Writing if sums cost 50 µs, not 21 | Writing, equal halves (what exo and MLX do) |
|---|---|---|---|---|
| 4B dense, 4-bit | ×0.78 / ×0.90 | ×1.01 / ×1.14 | ×0.80 / ×0.93 | ×0.88 / ×1.03 |
| 35B with 3B active, 4-bit | ×0.84 / ×0.96 | ×0.93 / ×1.05 | ×0.77 / ×0.89 | ×0.88 / ×0.99 |
| 32B dense, 4-bit | ×0.81 / ×0.93 | **×1.31 / ×1.44** (24 to 31, 18 to 26 tokens/s) | ×1.18 / ×1.32 | ×1.01 / ×1.22 |
| 70B dense, 4-bit | ×0.84 / ×0.96 | **×1.41 / ×1.53** (11 to 15, 8 to 12) | ×1.31 / ×1.45 | ×1.05 / ×1.27 |
| 70B dense, 8-bit | ×0.84 / ×0.96 | **×1.47 / ×1.60** (6 to 8, 4 to 7) | ×1.41 / ×1.55 | ×1.07 / ×1.30 |

- **No better than the Studio alone:** small models, models with few active experts, and reading a prompt with any model
  split this way.
- **Splitting by speed is what makes it worth having.** With equal halves a large model gains 1 to 7% on the 40-core Studio; by speed, 30 to 47%.
- **Long prompts could gain with whole layers on each Mac instead**, up to ×1.5 to ×1.6, if one Mac reads the next piece of
  the prompt while the other finishes this one. Writing then gains nothing. MLX's own whole-layer split doesn't overlap the pieces, so this is
  a ceiling, not a plan.
- **What would change the answer** is the cost of one sum, so cable day measures it first.

### When the planner would use a pair

Only when it is priced lower than the Studio alone, counting **both** Macs as busy. With other work waiting, 1.4 times the
speed for 1.5 times the hardware is a loss, so the pair is for a model that doesn't fit, or for when the mini
has nothing else to do.

## What sharing the mini costs the agents

The mini is where the agents live. During this work it had about half its 64 GB in use, 69 GB of disk
free and more than 100 programs waiting for its 18 cores.

- **Files and parts (steps 1 and 2): little.** Files cost short bursts of processor time and disk. The mini has been closed to shared
  jobs since December 24, to keep it quick for the agents. Step 2 gains nothing until the owner opens it to a few parts at a time.
- **A split model (step 3): a lot.** At its share of about a third, a 40 GB model takes 14 GB of the mini's memory for as long as it is loaded, plus
  its part of the conversation. The GPU is busy for every token, so screens and local tools stutter. One processor
  core waits in a loop for the cable.
- **It works the other way too.** The Studio waits for the mini at every sum, twice a layer. When the agents keep the
  mini busy, the pair can fall below the Studio alone. The prediction below assumes a quiet mini.
- **Each needs the other up.** Restarting the mini ends the model on both.

So: steps 1 and 2 with the mini as it is; step 3 only while the agents are quiet, or after they have moved to another Mac.

## The one visit

Direct memory can only be turned on in Recovery, by hand, on each Mac. Agents can do everything else remotely.
Before the visit agents bring both Macs to the same macOS build, because
[exo reports](https://github.com/exo-explore/exo#enabling-rdma-on-macos) that ports may not find each other otherwise, and stop the work on the mini:
its restart stops every agent.

1. **Studio, first setup.** Finish macOS setup and join it to Mycelium. In System Settings: Users & Groups, log in
   automatically; Energy, prevent automatic sleeping and start up after a power failure.
2. **Cable.** One Thunderbolt 5 cable from any Thunderbolt port on the mini to one on the Studio.
   [Not the Studio's port next to Ethernet](https://github.com/exo-explore/exo#enabling-rdma-on-macos).
3. **On each Mac, one after the other:**
   1. Shut down.
   2. Hold the power button until "Loading startup options" appears. Choose Options, then Continue, and sign in if asked.
   3. In the menu bar: Utilities, Terminal. Type `rdma_ctl enable` and press Return.
   4. Restart from the Apple menu and log in.
4. **Check, before leaving.** On each Mac, Terminal: `rdma_ctl status` says enabled, and `ibv_devinfo` shows one port as `PORT_ACTIVE`.

Afterwards, remotely: take the cable's port out of the Thunderbolt Bridge on both Macs and give it its own addresses, which
[MLX requires](https://ml-explore.github.io/mlx/build/html/usage/distributed.html). Then run `link.py` and `measure.py` as the README says.

For steps 1 and 2 alone, only 1 and 2 above are needed.

## What each owner would be asked for

| Owner | Needed |
|---|---|
| `v7/files` | `PeerEndpoint.Addresses`; `index.Holders` listing each; a remembered rate for each address in `transfer.nearest`; the rates in the holdings report |
| `v7/follow` | The same address list for a donor |
| `v7/learn` | A file rate for each pair of machines beside `FetchRate` |
| `v7/pour` (planner) | The rate for a pair in the price of getting ready. For step 3: a route on two machines, priced as both |
| Worker and `v7/core` | For step 3: the cable in the inventory (`link.py` shows where macOS keeps it), the pair ID on grants, one withdrawal for both, ready then go, and ending a half when the cable or the other half goes |

## Cable day

In this order, and each decides whether the next is worth it:

1. `link.py` on both: each names the other's port.
2. Copy a 20 GB file both ways. Expected: 700 MB/s or a little more, the code's own limit.
3. The parts job on both, against the two alone.
4. `measure.py link` with `--backend jaccl`. The prediction rests on 21 µs a small sum and 3.3 GB/s for large ones.
5. `measure.py pair` on a 32B dense model against the Studio alone. **Build step 3 only if this writes at least 1.15 times as fast**, or a
   model we want doesn't fit on the Studio.
6. Pull the cable during 2, 3 and 5.
