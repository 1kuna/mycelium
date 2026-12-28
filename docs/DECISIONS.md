# Decisions

The [approved design](design-proposal.md) is the product spec. This file holds only the maintainer's decisions, with dated sources and stable MY anchors. Their words govern: a line marked as a reading is an agent's, and gives way when it doesn't fit them. Earlier wording is in git history.

## Current rulings

### Environment preparation and start windows

- Zach, 2026-12-14: "why is there a 16gb limit? there shouldnt be a limit
  for jobs that doesnt even make sense". No fixed size ceiling on a job's
  environment build or data; the only bound is the room the host actually
  has (free space above its floor, or its Mycelium storage reservation).

- Implementer's reading, 2026-12-24, replacing the one for #3024. A relative
  production start window pauses while Mycelium has the job's environment
  still to prepare: waiting for a build slot, RAM or disk, building in any
  phase, or waiting to retry. It also pauses after a grant that still has an
  environment to install or an extension's check to repeat. It binds on a
  silent machine, a machine that can't run the job, and any other grant. Production preparation can
  take the slot from a lower class once its own disk, RAM and retry checks
  pass. A build needs no idle CPU core, because it shares the processors at
  the priority of the job it is for (#4037, 2026-12-24). Busy capacity pauses the
  relative window under the existing placement rules. An absolute
  `start_by` and `give_up_at` continue to run.

<a id="my-75"></a>

### Job failures and completion wakes

- Owner-fixable launch refusals end the job as failed with the cause and the action to take. Waits for memory, capacity, inventory and rank keep their existing behavior. (MY-75)
- Check every independent prerequisite available at submission and recheck mutable prerequisites before launch. Return all known submission errors together before queuing. On any terminal failure, send one completion to the submitting agent's registered receiver with the known errors and what to fix. A move, retry or hold that keeps the job alive sends no completion. (MY-75)
- An agent learns that its work is over in the most token-efficient way: one signal when the entire job finishes, fails, or fails because it stalled. Waiting in the queue is not a stall. No wake per job or per event by default. Detect stalls without hardcoded limits. Method, the implementer's reading rather than Zach's ruling: silence is compared with earlier finished runs of the same job, and a stalled job is reported but keeps running ([#1504](https://github.com/1kuna/mycelium/issues/1504)). (MY-75, 2026-12-22)

<details><summary>Sources</summary>

- MY-75, relayed by the robotics orchestrator, 2026-12-09, after a launch refusal in a consumer project: “why would it pause instead of saying there's an error and to resubmit? pausing it makes the agent think it'll resume without action, no?” and “and yes it should've sent a follow up so the agent fixes it. so tell mycelium”
- MY-75, direct from Zach, 2026-12-09: “if an agent submits a job that fails for any reason it should wake that worker saying the job is cancelled due to error and tells it what to fix. it shouldn't spam it errors though, mycelium should do all the checks it can and send all the possible things to fix in a single message so we don't keep waking our agents”
- MY-75, direct from Zach, 2026-12-22, correcting an orchestrator reading that every submitter should be woken by default: “idk if i said to wake agents when jobs finish. because we've [had] that kinda inefficient token blasting before and i definitely don't want that shit. i want the agent to know in the most token efficient way to know when the entire job has finished, failed, or failed due to a stall not a queue backup. idk how we'll consider stalls. also i agree with your point about no hardcoded limits”

</details>

### 1. One open, general cluster
<a id="my-52"></a><a id="my-06"></a><a id="my-11"></a><a id="my-01"></a><a id="my-29"></a><a id="my-13"></a><a id="my-64"></a>

- One mycelium is the cluster; a hypha is one machine, and its CPU, RAM and accelerators are components. (MY-06)
- Mycelium is an open, general compute platform for anyone to run anything anywhere. Any one consumer is an example, never the product definition. Machines join and leave naturally and seamlessly. (MY-11)
- An agent throws a job in the queue with at most light preconfiguration; Mycelium puts it on the machine that makes the most sense and runs it. No heavy user preconfiguration. (MY-01)
- Mycelium creates no work of its own. It is a queue that keeps submitted work running; agents choose priorities, and results go back to the submitting agent. The goal is a fully loaded queue running jobs on the machines effectively 24/7. (MY-52)
- Progress is measured by three numbers: idle hours while runnable work waited (about zero); jobs that name a machine without a real software reason (zero); and the share of the non-production week the GPUs are busy (rising). (MY-52)
- A queue that places whole jobs and pieces is the right shape, with no external scheduler. More machines speed up divisible work, not one indivisible job.
- Public docs and the public repository describe generic machines and job kinds. Deployment-specific production windows, host roles and project holds live in the local queue's policy or database, never hardcoded here. (MY-01, MY-29)
- Installation and normal operation need no Docker. (MY-13)
- Keep the web status page and npm environments.
- Keep one version of each feature: the single, latest or best one. Remove duplicate ways of doing the same thing and bloat that doesn't serve the product. (MY-64)

<details><summary>Sources</summary>

- MY-06, 2026-10-21. MY-29, 2026-11-01. MY-13, 2026-10-19.
- MY-11, 2026-10-19; 2026-11-29: “i want mycelium to feel like a natural and very magical experience. i just want to be able to put my machines into a compute cluster and take them out whenever i want to. … mycelium seems to just be getting more and more bloated rather than more and more seamless.”
- MY-01, 2026-10-23; 2026-11-12: “if any of my agents wants to run a job then they should be able to just throw it in the queue and mycelium takes it, puts it on the machine that makes the most sense for it, and runs it” and “i just don't want there to need to be a ton of pre-configuration by the user”.
- MY-01, 2026-12-17: “the main objective imo is the simplest and most elegant but effective way for my agents to send compute to my computers and mycelium just figures out which one is best to use.”
- MY-52, 2026-11-12: “mycelium isn't trying to create new work out of thin air. it's just a queue that keeps stuff running. … whenever a job finishes the results are sent to the agent that started them”; “a full loaded queue that runs jobs on my machines effectively 24/7”; “sure to those 3 yeah”.
- 2026-11-12, on the advisory thread's restatement of the destination and its bounds: “yes that's exactly what i want. you've got the idea right.”
- 2026-11-24: “no i've never manually used any features but it doesn't mean i don't want it.” On npm environments: “mycelium is meant for anyone to run anything anywhere and this is a public repo so uhhh keep it?”
- MY-64, 2026-11-29: “if there's duplicate ways of doing things and we just have a ton of bloat and tech debt that's not serving us then get rid of it. the thing i said was mostly for the visualization feature i had i think.”

</details>

### 2. Any software plugs in with one agent-written file
<a id="my-54"></a><a id="my-17"></a><a id="my-22"></a><a id="my-12"></a><a id="my-27"></a><a id="my-26"></a><a id="my-20"></a>

- An agent plugs any software in by writing one simple instruction file in its project. Profiles and extensions are one kind of file. (MY-17, MY-22)
- Extensions wrap existing software; their author owns package versions and platform variants. Mycelium provides environments, build hooks, qualification and placement, never application rewrites. (MY-12)
- <a id="portable-jobs"></a>An agent submits its usual command once, for whatever CPU, GPU or RAM it needs, and Mycelium works out where and how it can run. Agents that need the same model share one loaded copy instead of each making their own. Implementer's reading: find the requirements, prepare native versions, compare their results and explain what still limits the job ([#3694](https://github.com/1kuna/mycelium/issues/3694)). (2026-12-18, 2026-12-19)
- A job describes what its software needs and which variants exist (CUDA, MLX, XPU, CPU), never hosts, except for a hard requirement. Mycelium does as much of the porting work as it can so agents don't have to, and work runs on as many machines as possible. (MY-27)
- GPU work never falls back to CPU by default; a job may opt in. A job states the few things an agent cares about up front; the rest sits in an "advanced" section with good defaults. (MY-54)
- Strive for the best interoperability between platforms, so each job needs the least compatibility effort. Pending jobs' owners adapt their work to run on any fleet machine, so no machine sits unused. (MY-26)
- Agent-first: a user's agent installs the Mycelium skills, makes its software compatible and files sanitized issues on problems. In idle time the cluster studies its own telemetry to improve routing. (MY-20)

<details><summary>Sources</summary>

- MY-17, 2026-10-25. MY-12, 2026-10-19. MY-20, 2026-10-25.
- MY-22, 2026-10-27: “if you recommend merging them then i'm fine with it”.
- MY-27, 2026-10-31: “yes i like the variants model. whatever can simplify mycelium to handle all the work so agents don’t necessarily need to. and so things can run on as many machines as possible.”
- MY-54, 2026-11-12: “don't let gpu work fall back to cpu by default but i think we should make a config for the job that allows agents to say they're ok with that … there should be the major things they care about then the advanced shit that mostly doesnt change unless necessary”.
- Portable jobs, 2026-12-18: “can we make that universal job portability thing a v8 and start working on it and figuring out how it works?” 2026-12-19: “portable execution is a core feature i'd want.” “its cpu, gpu, ram, whatever is needed” “shared inference is part of "intelligence" because it makes more sense than creating copies of the same thing.” “the best part is no part”
- MY-26, 2026-10-29; 2026-11-20: “i just want to strive towards the best overall interoperability between platforms so the least amount of effort needs to go into compatibility as possible” (“per job i meant”); 2026-11-28: “the pending jobs owners should adapt their work to run on any of the machines in the fleet ([the CUDA node] going unused is an atrocity)”.

</details>

### 3. Mycelium owns placement
<a id="my-31"></a><a id="my-07"></a><a id="my-18"></a><a id="my-19"></a><a id="my-30"></a><a id="my-50"></a><a id="my-51"></a><a id="my-56"></a><a id="my-68"></a><a id="my-70"></a><a id="my-71"></a><a id="my-74"></a><a id="my-76"></a><a id="my-78"></a><a id="my-79"></a><a id="my-84"></a>

- <a id="my-86"></a>MY-86, 2026-12-27, implementer's reading of [#4349](https://github.com/1kuna/mycelium/issues/4349). An agent gives only the command. Mycelium works out the rest and remembers what is unusual for that project. Rare cases belong in short help pages. Settings are for real needs only. The maintainer said “the objectives for it, for agents to just be able to throw whatever they want there. And mycelium figures it out unless they need to specifically specify something.” and “make mycelium adaptable, while keeping it token efficient, and not having to bloat the context”.
- Telemetry is integral. Mycelium alone decides which machine runs work, which and how many devices it uses, and when work moves, and improves from its own measurements. Host and device pins are an optional, situational feature. (MY-31)
- Place work on the least valuable machine that fits; keep scarce machines for work only they can do. (MY-18) When work can run only on a scarce machine, portable work there moves elsewhere through checkpoint/requeue. (MY-26)
- Split work across machines that can run it, in parallel; a machine or variant joins a split only after its outputs match the reference. (MY-07, MY-19)
- Maximize speed and concurrency.
- A multi-GPU host is one machine. Fit each model on one card whenever possible and pack work using its measured memory needs. Shard a model across cards on one host when it exceeds one card's capacity and the command supports sharding. (MY-30, MY-74, [2026-12-09](#gpu-placement-2026-12-09)) Orchestrator's reading, 2026-12-22: use an idle card before sharing one, unless ready work needs that card to start now.
- Keep filling partly occupied cards. If four queued jobs can safely run together on two GPUs, run all four concurrently. Count missed usable capacity even while both cards show activity. (MY-52, MY-74)
- Production priority uses the priority tiers and preemption, not host-wide exclusion or special cases. (MY-30)
- No machine is hard-reserved. Production priority on a GPU host covers only its GPU, not the whole machine. (MY-50)
- When production needs a machine, Mycelium pauses lower-priority work there or moves it, so production doesn't wait. The consumer skill tells agents to save progress and explains the risk of not doing so. (MY-56)
- Interactive is a job class for live serving and local models for agents. (MY-76)
- Each job carries its own priority level, set by the submitter and ranked the same across every project: urgent work starts as soon as possible, and low work keeps idle machines busy only while nothing more important waits. It makes way for that and resumes later, within MY-84. Machines should almost never sit idle. (MY-78)
- A low-priority job is stopped only to make room for more important work, never at random, and a stop keeps its progress wherever that can be kept. (MY-84) Orchestrator's reading, not the maintainer's words: it makes way at once whenever its progress can be kept, because it has saved or because it can be put away whole, also before its first save. Only one that would have to start over is weighed: it keeps its place while stopping it throws away more time than the waiting job gains. Production and urgent work never wait for either to finish, and a job that only borrows room another one is waiting for always gives it back at once.
- Remove unnecessary mechanisms and use existing libraries wherever they cover the required behavior. Fix the design that keeps causing bugs instead of patching each one ([#3686](https://github.com/1kuna/mycelium/issues/3686)). (MY-79)
- The fleet's standard local agent model is Qwen4-35B-A3B with DFlash 2 and 256K context, served in interactive mode as a shared service to every authorized client, never specific to one project. It is the only served model; there is no second model to test. ([2026-12-13](#local-models-2026-12-13))
- Mycelium runs the models we want in the most optimized way for any request, on any machine they fit on. A client asks for a model and a context length. Mycelium picks the fastest qualified recipe and host from measured performance, memory fit, concurrency, queue time and correctness. New backends join only through qualification. No per-project special cases and no silent model swaps (#3249). ([2026-12-13](#local-models-2026-12-13))
- Mycelium tunes regularly used models by itself in otherwise idle time, on every machine each can run on, and sets the faster settings automatically. A model one job needed once is never tuned. This replaces operator approval for these settings. Implementer's reading: answers must stay correct, a win must repeat, and one step undoes it (#3701). ([2026-12-22](#self-tuning-2026-12-22))
- Authorized projects get an established coding-agent harness, such as Codex, Claude Code or Pi, running on the shared local model, not a custom wrapper. The local model has the same capabilities as cloud models, and knows it has them, within host and permission limits (#3252). ([2026-12-13](#local-models-2026-12-13))
- <a id="model-idle"></a>A served model loads on request and stays loaded until it has been idle for about two hours, or until its memory is badly needed elsewhere and it isn't generating tokens. Implementer's reading: a two-hour idle default for every engine, with earlier release under ranked reclaim once active turns finish. ([2026-12-13](#local-models-2026-12-13))
- <a id="models-on-demand"></a>A model request is answered by loading the model on whatever machine can run it, when it is needed. Users never provision or see "slots", pick machines, or wait for scheduled windows; concurrency inside a loaded engine is internal and sized by memory. ([2026-12-13](#local-models-2026-12-13))
- Shared chat moves off the large unified-memory node to one of the queue host's GPUs at 4-bit, at the same context, if it fits there and performs about as well, so the large node is free for training. ([2026-12-13](#local-models-2026-12-13))
- Only production or higher-ranked work can preempt interactive work. A preempted interactive job gets its full stop grace after SIGTERM to finish its current request. ([2026-12-11](#interactive-preemption-2026-12-11))
- Within one project and tier, work whose earlier stages are done goes ahead of that project's new root work.
- Production approval names what the work needs or is compatible with (Mac, CUDA, Arm, x86), never a specific machine. (MY-51)
- Any work that can run concurrently does. A lower-ranked job never starts ahead of a higher-ranked one unless there's spare concurrent room and no higher-ranked work is left waiting for it. (MY-70)
- Submitters make jobs portable: variants for every platform the job can truly run on, shardable where that is real, and honest peak memory. Mycelium owns placement and timing. Submitters never pick, reserve or avoid machines or cards for capacity, and never ask the owner to allocate hardware. (MY-26, MY-31, 2026-12-13)
- Scheduler problems get a holistic redesign that finds the gaps in the scheduler, not an isolated fix for each symptom. (2026-12-13)
- The replacement planner is judged by these rulings, not by matching the old scheduler decision for decision: it ships when it keeps rank order, stays within measured memory, protects production and fills machines at least as well as the old scheduler on a replay of production state. Where it decides differently and passes those checks, the difference is accepted. (MY-71)

<details><summary>Sources</summary>

- MY-18, 2026-10-25. MY-07, 2026-10-21. MY-19, 2026-10-25.
- MY-31, 2026-11-02: “picking the system, cards, amount of cards to use, when to transfer jobs, etc. is all on mycelium to figure out. truly a self improving, load balancing, local server cluster.” Pins: “okay as a feature but definitely i wanna keep them as optional and situational”.
- 2026-11-24: “mycelium should keep trying to maximize speed and concurrency. we have tons of machines this stuff can run on.”
- MY-30, 2026-11-02: “we can either split the cards or shard the models across both cards. mycelium should understand that and handle it, whichever way is most beneficial to the running projects … we need to stop with this whole [the production consumer] production paranoia stuff”.
- MY-52, MY-74, 2026-12-17, describing earlier versions: “if a system had 2 GPUs that were fully capable of running 4 different jobs at the same time that were in the queue, it would only have one of them running, instead of all four”. The count illustrates spare capacity and depends on the jobs.
- MY-50, 2026-11-12: “i dont want mycelium to just hard reserve the [CUDA node] at all. but yes if we're talking about priority then only the gpu not the whole machine.”
- MY-56, 2026-11-16: “we can pause other projects or move them to other machines when [the production consumer] needs to run so we don't spend time waiting.” 2026-11-23: “we should encourage agents to always add a way to make their work saved in case of stoppage with them being made known of the risk of not doing so in their skill file.”
- Stage ordering, 2026-11-23: “uhh, yes? but i don't really understand”.
- MY-51, 2026-11-12: “something like just naming what it needs. mac, cuda, arm, x86, whatever. … definitely not naming specific boxes absolutely not.”
- MY-68, 2026-12-01, relayed by the robotics orchestrator: “your work takes priority over [the social-media consumer]'s stuff so set your jobs higher than it”. Superseded by per-job priority (MY-78).
- MY-70, 2026-12-02, asked whether rank should move running lower-ranked work: “if any work can run concurrently than it does. lower ranked tasks do not run before higher ranked ones unless concurrent space is available and no other higher ranked tasks are remaining.” MY-78 now sets the priority that can interrupt other work.
- MY-71, 2026-12-02, asked to choose between (A) shrinking the old scheduler in place with exact behaviour, and (B) judging the new planner by the rulings (rank, measured memory, production protection, fill at least as well as the old scheduler on a production-state replay) and accepting intentional differences: “B then”. Asked after an exact-parity attempt diverged on 85% of 2,000 generated scenarios (#2467, #2674).
- MY-74, 2026-12-08, relayed by a consumer project's orchestrator: “i do want us to stop trying to split 1 model across 2 cards and would rather us fill up the cards with as much work as can intelligently be done. makes more sense to batch the model on a single card for multiple jobs while the other card does other work or to make both cards do smaller work and batch them all on [the CUDA node] than to shard it across 2 cards which is both slow and kinda nonsensical since the model fits on a single card already”. The earlier [v7 memory model](v7/memory-model.md) applied this as one card per job. The [2026-12-09 ruling](#gpu-placement-2026-12-09) limits that reading to models that fit one card.
- <a id="gpu-placement-2026-12-09"></a>2026-12-09, on the two-XPU host: “ive got a ton of gpu jobs for big models that i know need heavy compute. also the [two-XPU host] machine should have the ability to either shard across both cards for a model big enough or put jobs on separate cards where it makes sense. but it has to be intelligently crafted, not just a bunch of rules like [the previous release]”. Follow-up: “jobs should definitely squeeze onto one card when possible ... why shard 1 model across 2 cards when it fits on 1 and can batch twice (or more) on that one card? that's intelligent imo versus trying to shard across 2 cards with pcie as your bottleneck, makes no sense.” The two cards lack peer-to-peer DMA, so sharded work pays the PCIe transfer cost.

- MY-76, direct from Zach, 2026-12-09: “yes add an interactive tier because that could work for spinning up local models for agents”.
- MY-78, 2026-12-15, relayed by a consumer project's orchestrator: “allow jobs to have priority levels lol. thats like the point. i want some things to run immediately but queue up things that i may want to run when the machines are quiet and nothing important is waiting. because i'd always have the machines running no matter what pretty much.”
- MY-84, 2026-12-24, relayed by the Mycelium orchestrator, asked whether a low-priority job that would have to start over may keep its place while stopping it costs more than the waiting job gains: “the low priority one i don’t understand. yes? idk why we’d randomly cancel it.”
- MY-84, 2026-12-24, on that answer: “Going back to the low priority thing, I thought we saved work at every step, and that was how it would continue on other machines. So if we cancel a low priority job or a stop a low priority job for more important work, wouldn't it save no matter what, since the transfer function would have to do the same thing?”
- MY-79, 2026-12-15: “can you follow the astra plan with some workers to make the changes and refactor so we stop adding to bullshit that just breaks everything? if it's wired badly then make it not wired badly lol”
- MY-79, 2026-12-17: “your objective is to resolve all the design issues, to get mycelium to reflect my vision, and to simplify the codebase significantly. right now everything is terribly overengineered and we keep fixing bugs that only come up because of our bad design.”
- MY-79, 2026-12-17: “yeah lets get rid of all this unnecessary bullshit and use existing libraries wherever we can”
- <a id="interactive-preemption-2026-12-11"></a>2026-12-11, direct from Zach: “i meant yes for preemption whatever”, approving the recommendation after a lower-ranked experiment preempted a live model server with zero grace and interrupted its current request.
- <a id="local-models-2026-12-13"></a>2026-12-13, on local agents: “the only local model we should be trying to use is qwen4 35b-a3b with dflash 2 and as many hacks for speed as we can use. along with 256k context. it should be using the interactive mode”, then “why did myce make it isolated? i just wanted us to have local agents that ran well. that should be a typical thing that can be served generally not specific to the [consumer] project”. On the general goal: “it should be able to run the models we want in the most optimized manner for any request and on any system it can fit on basically”. On harnesses: “stop the run and have mycelium integrate a decent base harness like codex or claude code or pi agent” and “The local model should have the same capabilities and knowledge of the same capabilities that the cloud models have.” On keeping models loaded: “i don’t have a second model for us to test and no it shouldn’t be loaded all the time but there should be like a cooldown, like it’s loaded until we either need the space desperately and it’s not generating tokens or until a cooldown of inactivity like 2 hours or something maybe”. Moving shared chat to the queue host was relayed from Zach by the robotics orchestrator the same day. Same day, after seeing "zero [model] slots, 14 jobs waiting on [the large node]": “I don't know why we have slots. That doesn't make any sense. We should just be able to start a job or start a request, and that job goes to an available machine. I don't like this whole starting slots bullshit because that's very like forced and prescriptive … I want it to be good, seem smart, and be like on demand whenever we need it, not just like a scheduled downtime type thing”.
- <a id="self-tuning-2026-12-22"></a>2026-12-22, on tuning served models: “opportunistically, it needs to run that model whenever nothing else is running to figure out what the best inference parameters would be, and then set those. So it's basically like automatic benchmarking in the background to learn and improve itself.” “if jobs are running, and we only need a model for, like, one job one time, then I wouldn't want it rerunning that. But if it's something that we're using regularly [...] then those would need to be optimized on every machine that it can run on.”
- 2026-12-13, relayed, on portability: “mycelium isn't meant to be prescriptive like you're forced to check what's available. you make the job capable to run on whatever machine and whenever any machine is available, mycelium takes the job.”
- 2026-12-13, on the scheduler: “I feel like that's a scheduling logic issue, where you need to rethink the design, and think about where the gaps are in the scheduler, rather than how to solve this problem in isolation”.
</details>

### 4. Automatic and smart, with no arbitrary limits
<a id="my-34"></a><a id="my-44"></a><a id="my-58"></a><a id="my-59"></a><a id="my-60"></a><a id="my-61"></a><a id="my-62"></a><a id="my-63"></a><a id="my-65"></a><a id="my-69"></a>

- Mycelium is fully unmanaged, automatic and smart. Bugs are fixed as they come. (MY-30)
- No arbitrary fixed limits. Limits are smart and dynamic, derived from the running system, because Mycelium must work for any system and workload. (MY-34)
- Mycelium runs whatever can run on the hosts, with no approval by the queue owner. (MY-44)
- Fleet machines keep about 40 GiB of disk free, every fleet machine, not only the agents' workstation. (MY-58)
- Proactively reclaim idle worker cache to leave headroom above the admission floor. Keep live, queued and production references. (MY-58)
- An attempt that grows past its expected peak while the host is inside its memory reserve may be stopped at once, in any tier. Production attempts are the kernel's preferred out-of-memory victims ahead of host programs. (MY-59)
- Memory admission follows the memory v2 design ([approved text](https://github.com/1kuna/mycelium/blob/2b240b2b5318b2ae95638d88efbb8ef84fab8db8/docs/design-memory-v2.md); [current behaviour](v7/memory-model.md)). (MY-60)
- CPU work is charged the cores it actually uses, learned from its runs. (MY-61)
- The agents' workstation accepts test jobs within a small allowance. (MY-62)
- Mycelium uses the memory a machine actually has free, as any app would, with no fixed per-machine ceiling. The agents' workstation slice (MY-45, MY-62) and the CUDA node's 4 GB reserve (MY-48) stay. (MY-63)
- Machines join and leave seamlessly per the [seamless-membership design](https://github.com/1kuna/mycelium/blob/2b240b2b5318b2ae95638d88efbb8ef84fab8db8/docs/design-seamless-membership.md). When the owner returns, a lent machine's jobs freeze; those that can save move and continue elsewhere, the rest stay frozen. A plugged-in lending machine stays awake. Mycelium gets a menu-bar icon. (MY-65)
- Served models get no reasoning budget or thinking cap. Generation length is bounded only by the caller's harness context limits and compaction.
- Collapse duplicate paths to the one the [approved cut list](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/single-path.md) names: one status reason and renderer; the measured-memory rule only (declared sizes and `job resize` go); remove production leases, the `/v1` model endpoint and catalog, NAS output delivery and scoped credentials; one `inputs` map (shared inputs and model snapshots fold in); adapter entries with variants for extensions; accepted backends plus one reasoned pin; `leave` plus one off-limits switch; `local_files` checkpoints; `myce result` with 3-day retention; reservations as a job asking for its machine alone; one pause/resume. (MY-69)

<details><summary>Sources</summary>

- MY-30, 2026-11-02: “i want it to be fully unmanaged and automatic and smart. if we run into bugs then we'll fix them.”
- MY-34, 2026-11-05: “i don't want us to just have a bunch of arbitrary limits on things. i'd rather it be smart then try to be blindly safe” and “it needs to be smart and dynamic rather than hardcoded because we're releasing this publicly so i needs to work for any system combination and any workload”.
- MY-44, 2026-11-10: “i don't like that things need to be approved by you. mycelium needs to be able to run whatever can run on my systems. this is just excess friction”.
- MY-58, 2026-11-26: “the floor is not only for the agents machine … how the fuck will we install anything with only 10gb left on the disk? … clear out all the bullshit on there”.
- MY-58, relayed 2026-12-09, after a disk cleanup recovered little space: keep healthy disk headroom proactively, with “keep about 20% of the disk free, or 150 GiB, whichever is smaller” as the suggested target.
- MY-59, 2026-11-26: “i guess i’ll go with your recommendation for both”.
- MY-60, 2026-11-27: “yea i approve.”
- MY-61, 2026-11-28: “i’ll go with your recommendation”.
- MY-62, 2026-11-28: “uhh if we can allocate some small amount of space i guess the agents mac can accept test jobs”.
- MY-63, 2026-11-29: “i dont like this fixed ceiling that we keep assigning to machines icl. like why cant mycelium use what the machine supports just as any app would be able to?”
- MY-65, 2026-11-29: “yes for all but 4. i think menu bar icon should be something we add for mycelium definitely.”
- 2026-12-14: “we should never set a reasoning budget. it should be unlimited. if its gonna compact then it'll compact based on the harness limits we set”.
- MY-69, 2026-12-01, on the cut list (items 1, 2, 5, 6, 7, 9–13, 16): “i think i approve them all”.

</details>

### 5. Fleet roles and the queue
<a id="my-45"></a><a id="my-08"></a><a id="my-40"></a><a id="my-48"></a><a id="my-57"></a><a id="my-72"></a>

- The queue host is the only machine running work 24/7: every project's always-on services, kept light so its GPUs stay in the fleet. Every other machine is an on-demand node. The agents' host stays a node under stricter limits. (MY-45)
- Adding a supported machine type takes one command. (MY-08)
- The CUDA node keeps a 4 GB owner memory reserve. (MY-48)
- The owner's personal machines, including the RTX 4090 Windows desktop, lend compute only while the owner switches them on. They're off by default, with a simple on/off app (#2682). On lends fully: the owner's own use doesn't freeze or move the work, and Off is the only thing that takes it away. This replaces MY-57's "entirely off limits". (MY-72)
- Mycelium uses the queue host's GPUs while the production editor service runs there. That service uses only the host's CPU, so the fix is keeping Mycelium's disk I/O from starving it, not keeping Mycelium off. (MY-50, 2026-12-13)
- Spread queue state across fleet machines. Make decisions transactional so two machines cannot start the same attempt and losing one machine preserves the whole queue. Simplest and best first. [Design](design-queue-failover.md). (MY-40)
- The split queue's first members are the large unified-memory node and a dedicated small Mac, not the agents' host, whose disk is nearly always full. The goal is spreading load across every machine instead of piling it on one. (MY-40, 2026-12-13)
- Contention between the queue and jobs on one machine is fixed by spreading the queue across machines, never by adding hardware such as a dedicated queue disk. (MY-40, 2026-12-13)
- Orchestrator's reading, not the maintainer's words (2026-12-24, [#1176](https://github.com/1kuna/mycelium/issues/1176)):
  - Three machines each keep a full copy of the queue. No one machine then holds the state, which is what MY-40 asks for.
  - A result waits until its files are on two machines. A project's data rules come first: if they allow no second place, today's behaviour stays and status says so.
  - With two computers, a person starts the second queue.
  - A project's owner can name the only places its data may be stored. Other machines may process it briefly. The copies of the queue follow the same rule.
  - The queue picks its members itself. It avoids machines someone works on and ones short of disk, and an owner can rule a machine out.

<details><summary>Sources</summary>

- MY-08, 2026-10-21.
- MY-45, 2026-11-11: “the only machine that should be running... work, 24/7, and in the background, is the [dual-GPU queue host]. And then everything else should just be, like, an on demand node.” The agents' host “is still part of Mycelium, but it's got... harsher limits”.
- MY-48, 2026-11-12: “[the CUDA node] let’s do 4gb”.
- MY-57, 2026-11-25: “no the 4090 is entirely off limits”.
- MY-72, 2026-12-02, superseding MY-57: “i want to have mycelium on my personal PC but i want to be able to just turn it on when im away and my pc is on and turn it off when im using it and just off by default honestly.” Same message, on the laptop: “maybe a "enable while closed and plugged in" or something”. Timing: “add it to the plan to have soon”; not joined yet. 2026-12-03, picking the app's design: “i mix between A and C, but i'm leaning C.” On the owner's own activity: “for touching the trackpad i think keep it running even if im using it. sometimes i'll watch youtube while agents use my gpu for harder work”.
- MY-40, 2026-12-12, current ruling. “the information is spread across the entire organism. So it shouldn't just be sitting on one node. It should be split across all nodes and find a way to... balance that so it's... sort of transactional, so there's no collisions... if one machine goes down, it doesn't take down that part of the queue”
  Earlier direction, 2026-11-09. “i want the queue to be something the machines share rather than just running on one machine. … that way if a machine goes down, nothing is truly lost.” 2026-11-25. “every machine is meant to be additive to the collective not just cripple it” and “i want simplest and best before we start trying to be cute and safe”. On the earlier design, “you can implement the shared queue idk what you had to ask me but i trust you got it right”.
  2026-12-13, declining a dedicated queue disk for the queue host: “no for a second ssd i told you we need to have the jobs split across all machines i dont understand why you keep pushing for a new ssd”. Same day, on members: “yes, if you need a small copy of the queue running around the clock on [the large unified-memory node] and [a small Mac], that's fine, I would prefer that you have it on one of the [small Macs] that isn't hosting all the agents because the disk is almost always full on that one anyway … whatever you need to do, for us to switch to a split queue, so we can reduce the load across not only the [queue host], but all the machines”.
- 2026-12-13, on the queue host: “obviously, yes. Mycelium should be able to use the [queue host] while [the production editor service] production runs on it. [The production editor service] doesn't use the [queue host] at all. It only uses CPU.”

</details>

### 6. Releases and deploys
<a id="my-66"></a><a id="my-28"></a><a id="my-33"></a><a id="my-39"></a><a id="my-35"></a><a id="my-21"></a><a id="my-32"></a><a id="my-55"></a>

- Tested fixes deploy to the fleet without asking. Roll back if the queue is unhealthy. (MY-28)
- Release as often as needed. Releases must not run massive release test suites or take the system down to update. (MY-66, revised 2026-12-09)
- Work, merge and deploy normally right up to 8:00 a.m. ET on a production morning. No pre-production freeze, holds the day before, canary gates or asking about deploy timing. (MY-32, MY-33)
- Be ready for production on scheduled production mornings, and don't patch during a successful production run; critical updates may still deploy during one so other work doesn't stall. (MY-33, MY-39)
- Updates roll out automatically with minimal downtime, for example between jobs; a critical update may stop work to apply at once. (MY-35)
- Mycelium updates its binary without emptying machines; running work keeps running. (MY-55)
- One fast, easy command updates Mycelium on every machine. (MY-21)

<details><summary>Sources</summary>

- MY-28, 2026-11-01.
- MY-66, 2026-11-29: “sure yeah” (to at most one release a day). Revised 2026-12-09: “1 release a day doesn't need to stay. i just didn't want us to run massive release tests or take down the system for updates”.
- MY-32, 2026-11-02: “i agree with your recommendation for the production rule removal”. 2026-11-30: “STOP BEING PARANOID ABOUT CHANGES THE DAY BEFORE PROD RUNS. YOU WILL WASTE HALF THE WEEK DOING FUCKING NOTHING. WORK UNTIL 8AM THE DAY OF PROD RUNS EVERY TIME.”
- MY-33, 2026-11-03: “Be ready for production [on the scheduled production mornings] and don't patch during a successful production run.”
- MY-39, 2026-11-09: “depending on patch time (which we should work on making quick) critical updates should be able to run during [the production consumer's] production runs. because i don't wanna have the rest of my work stall”.
- MY-35, 2026-11-06: “automatic update deployments that run without needing to take an entire system down … or for it to have minimal downtime like between jobs unless it’s critical and needs immediate deployment”.
- MY-55, 2026-11-16: “im saying mycelium should be able to update without emptying them”.
- MY-21, 2026-10-27: “make a fast and easy way to update the version on all hyphae seamlessly”.

</details>

### Reliability first
<a id="my-80"></a><a id="my-81"></a><a id="my-82"></a><a id="my-83"></a><a id="my-85"></a>

- Making Mycelium dependable is the top priority. Dependable means stable, and also that every machine able to do waiting work is filled with it. (MY-80)
- Mycelium decides what runs where, so agents never spend tokens working it out. It should run for anyone, on any mix of computers. (MY-80)
- A small local model that helps with decisions is an idea to research, as an option for fleets that can host one. (MY-80)
- The Windows app waits until Mycelium is popular. (MY-80)
- Experimental work is proven before it merges, and the repository is kept clean and organized as the public project it is. (MY-80)
- A project can run its uncommitted changes. (MY-80)
- Tests may run on GitHub-hosted runners while those are free for public repositories. (MY-81)
- Mycelium is released under the MIT License. (MY-82)
- Work isn’t tied to the computer it runs on, and no computer repeats finished work. Both are carried through until they fully work ([#3969](https://github.com/1kuna/mycelium/issues/3969), [#3970](https://github.com/1kuna/mycelium/issues/3970)). (MY-83)
- Features that have been added are turned on, so that they get tested in use. (MY-85) Orchestrator's reading, not the maintainer's words: this covers moving running jobs, copies of running jobs, Linux guests, and GPU jobs rebuilt for another maker's GPU. Each goes on once its known faults are fixed. For guests and copies that is [#4047](https://github.com/1kuna/mycelium/pull/4047), and for rebuilt GPU jobs the correction for 16-bit numbers.
- Reliability comes along with new features, not instead of them. (2026-12-22)
- Working, stable and smart come before hardening against unlikely attackers. (2026-12-23) Implementer's reading: customer data and credentials still stay private.
- Orchestrator's reading, not the maintainer's words: the proof before a merge is short and automatic, so MY-66 (no massive release tests) and MY-33 (no holds before production mornings) still stand, and an outage fix never waits for it. Production jobs still run committed source.

<details><summary>Sources</summary>

- MY-80, 2026-12-22: “primarily just getting it like actually functional because we've been kind of churning on it for a couple months and it's just not that good. not that reliable. And that's the main thing I'm concerned with”; “the way we test experimental stuff, it gets proven in a way before it's merged. And like, we start treating this as a public repo as the public repo that it is. So like making things cleaner, making them more organized”; “mycelium should be able to run everything”, on uncommitted changes.
- MY-80, later the same day: “what I mean by reliability is, yes, the stability, but also like actually filling up machines that are capable of doing the work”; “the purpose is to not have agents talking to each other and wasting tokens figuring out what should go where, just make a piece of software that's intelligent enough to figure it out”; on a local decision model, “maybe it could be … a toggleable option … It's just ideas that I had. You can do the research and figure it out”; “I don't really care about the Windows thing right now. Um, I would consider that, like, once... [Mycelium] gets popular”.
- Features, 2026-12-22: “i want us to focus on intelligently and elegantly built software that just works along with making all the cool features”.
- Security order, 2026-12-23, after reviews held back attaching a computer: “yeah don’t worry about security vulnerabilities before you get the full product working and stable and smart lol”, “especially in an unrealistic situation like that”.
- MY-81, direct from Zach, 2026-12-22, withdrawing a request made the same evening to move every test off GitHub-hosted runners because of their cost: “oh if they don’t charge for public repos then it’s fine to keep them on github my bad”
- MY-82, 2026-12-23: “go with MIT for the license”.
- MY-83, 2026-12-23, on the orchestrator’s proposal: “save it so you can make sure we work on that till it’s done and fully functioning”; “yes i’d like you to work on it”.
- MY-85, 2026-12-24, relayed by the Mycelium orchestrator: “you can enable the features that you added because we need to test them somehow.”

</details>

### 7. One runtime; fix forward
<a id="my-03"></a><a id="my-42"></a>

- Maintain one runtime. Earlier versions live only in tagged history: no compatibility layers, old-version fallback or automatic rollback machinery. Fix forward. (MY-03)
- Only the previous release interoperates, for rolling upgrades; drop older migration code. (MY-42)
- Mycelium's only users today are the maintainer's own projects. When a job, CLI or API contract changes, switch them all overnight and delete the old form in the same change, with no compatibility period. (2026-12-08)
- Avoid fallbacks unless one is absolutely necessary. A bug often means the scenario was seen the wrong way, so rethink it before adding an exception. (2026-12-03)

<details><summary>Sources</summary>

- MY-03, 2026-10-22.
- MY-42, 2026-11-10, on “current and previous release only”: “yes drop old migration code”.
- Contract changes, 2026-12-08: “switchover period happens at night and we don’t keep a backwards compatibility since the only thing that uses mycelium are my projects in t3. nobody else.”
- Fallbacks, 2026-12-03: “i hate fallbacks unless absolutely necessary. if a bug comes up, it’s often from looking at a scenario the wrong way imo. it’s a rethink process not an exception in many (but not all) cases!”
- Rollback, 2026-12-09, relayed by the Mycelium orchestrator: “i guess end the rollback period? i never really wanted one so sure.”

</details>

### 8. Iterate fast
<a id="my-16"></a><a id="my-53"></a><a id="my-41"></a><a id="my-38"></a><a id="my-37"></a><a id="my-04"></a><a id="my-02"></a><a id="my-05"></a><a id="my-09"></a><a id="my-14"></a><a id="my-15"></a><a id="my-77"></a>

- Merge when the tests that cover the change and CI pass, and fix breakage forward. Test tooling may be changed, reset or cleared when it blocks work. (MY-41)
- Review related changes together, after a few of them or before a big release, never after every change. (2026-12-13) Still get an independent review of the final head for hardware movement, customer data or its recovery, concurrency, security, or other irreversible effects, and merge once it finds no likely problems. Rare crash windows and deliberate misuse become follow-ups. (MY-77)
- A release uses `main`'s CI results. It has no full test run of its own. (MY-66)
- No repetitive CI runs; run tests where they make sense.
- Priority 1 is a faster test suite; priority 2 is faster iteration. Pause the queue or fleet when that lets changes land. (MY-38)
- Development never waits for the fleet, and fleet tests are trimmed to the essentials. (MY-37) Builds, test suites and other heavy work still go to the other computers whenever they can take them, so the agents' workstation stays responsive. (2026-12-24)
- Tests cover behaviour, security and real incidents. A test of something a user, agent or program sees or relies on stays; a test of internal details only may go when another test exercises that code. (MY-04, MY-53)
- Share normal Go build and module caches; remove rebuildable per-run scratch when done. (MY-02)
- A blocked track blocks only itself. (MY-05)
- An explicit orchestration pause stops the orchestrator until resumed. (MY-15)
- Prove features on Mycelium's own workloads before integrating a consumer, through its extension and a small seam. (MY-09)
- Verifiers judge product evidence; process self-audits don't block working packages. (MY-14)

<details><summary>Sources</summary>

- MY-04, 2026-10-22. MY-02, 2026-10-23. MY-05, 2026-10-22. MY-15, 2026-10-17. MY-09, 2026-10-21. MY-14, 2026-10-19.
- MY-41, 2026-11-09: “get rid of the fresh independent review [requirement] honestly. get rid of whatever rule is telling you our test tooling is untouchable. and get rid of whatever other bureaucratic [process] you've got. … i work fast and messy. if something breaks then [so be it], we just fix it.”
- CI, 2026-11-09: “yes skip CI runs i think. we should be running the tests where it makes sense not repetitive nonsense that just wastes compute for no gain.”
- MY-38, 2026-11-09: “if you need to pause the queue to update and make iteration faster i'd prefer you did that rather than just constantly waiting. … top priority is faster test suite and second priority is faster iteration”.
- MY-37, 2026-11-09: “iteration should not be dependent on the availability of the nodes”; 2026-11-24: “development should not depend on the fleet so we should instead just minimize those tests to the essentials.”
- MY-53, 2026-11-12: “i agree with your recommendations”.
- MY-77, 2026-12-09, answering "A" to the orchestrator's option A: for safety-critical changes, merge once an independent review finds no likely problems; rare crash-window and deliberate-misuse findings become tracked follow-ups fixed one at a time. (Option B, iterate until a review is fully clean, was declined.)
- Reviews, 2026-12-13: “have a review, not even after every feature is finished, really, as much as like in chunks. So, like, absolutely not after every change”, but “after every few changes, or like before every big release, we do a review”. Later that day: “get rid of a lot of the "multi round reviews" and "safety gates" you have”.
- Heavy work, 2026-12-24: “i wanna reduce the load on the agents mac a little so the other computers can take some of the load.” “keep whatever NEEDS to run on this mac here and offload whatever else possible to mycelium”.

</details>

### 9. Jobs never see secrets
<a id="my-23"></a><a id="my-24"></a><a id="my-25"></a>

- Jobs never inherit `MYCE_TOKEN`, and the fleet token is never exposed. Same-user native jobs need a kernel boundary; `0700` alone is not enough. (MY-23)
- Plain native jobs stay unsandboxed by default in v1; `isolation: sandboxed` opts in. (MY-25) Extensions are sandboxed unless they declare `isolation: unsandboxed` with a reason. (MY-24)

Implementation, [#3027](https://github.com/1kuna/mycelium/issues/3027). Dedicated macOS workers with the job helper run plain jobs under separate standard accounts. The worker owns the credential, and sandboxed jobs and extensions keep Seatbelt. Other macOS workers still apply Seatbelt in every mode. See [native isolation](native-isolation.md).

<details><summary>Sources</summary>

- MY-23, 2026-10-27 ([#177](https://github.com/1kuna/mycelium/issues/177), [#219](https://github.com/1kuna/mycelium/issues/219)). MY-24, 2026-10-27. MY-25, 2026-10-28. Limits are in [native isolation](native-isolation.md).

</details>

### 10. Files
<a id="my-73"></a><a id="my-36"></a><a id="my-47"></a>

- Every NAS input is copied to the executing machine's local disk and processed there, so the network is never the bottleneck. (MY-36)
- Finished jobs' files are kept for 3 days, then reclaimed. (MY-47)
- Exclude the managed job-file folder from the storage server's recycle bin so expiry can release space. Zach, 2026-11-26, relayed by the Mycelium orchestrator, “lets just exclude mycelium's job file folder from the recycle bin”. [#3757](https://github.com/1kuna/mycelium/issues/3757)
- The queue keeps a finished job's records for 7 days, then deletes them: the job, its attempts, logs, ledger and observations. Learning keeps only what the planner reads, as compact folded totals. (2026-12-14)
  - Implementer's reading, 2026-12-14. A job goes 7 days after it finishes, once every attempt's release is confirmed and its deletion receipt is 7 days old, and while no live job names it. The commit journal (change log, events, event receipts), which nothing in production reads, keeps 24 hours. Capacity misses keep their 24-hour window and completion deliveries their 72 hours.
- Mycelium is bandwidth, processing and storage efficient. Storage works in any fleet: on a NAS when there is one, on fleet machines' disks near where content is used when there isn't, or on machines the owner designates. It keeps redundant copies so data survives a storage machine going offline. Zero configuration by default, with as much owner control as wanted (#3244). (MY-40, 2026-12-13)
- Dedicated machines that are already awake may serve, verify and repair fleet files between jobs at background priority. They're never woken for it, and it never stops them sleeping. (MY-40, 2026-12-13)
- Mycelium job files don't live on the agents' host. It keeps job data there only while an attempt runs (#3247). (2026-12-13)
- Retire the six consumer-facing file features named in plan item 7's retirement inventory, as recommended there (MY-73):
  - per-project file retention: drop now;
  - legacy checkpoint formats: set a cutoff, then drop them in the next release, after the queued work that still uses them has moved to the current format;
  - old off-limits command spellings and old recovered-result fields: drop once the previous-release window (MY-42) has passed;
  - old input maps: retire once consumers have switched;
  - NAS result delivery for extensions and downstream jobs: retire after migration.

<details><summary>Sources</summary>

- MY-36, 2026-11-08: “i think any files should transfer to the machines it's being processed on from the nas because processing bottleneck shouldn't be network because then local benchmarks become entirely irrelevant.”
- MY-47, 2026-11-11: “keep finished job files for 3 days but clear out whatever’s stale right now so we can make space”. 2026-11-27: “ill keep it at 3 days”.
- 2026-12-14, after the queue outage, on keeping every record forever: “7 days is fine unless we need to use those records for learning. if not then get rid of it. we just need this shit fixed asap”.
- 2026-12-13, on storage: “we need to make mycelium bandwidth, processing, and storage efficient. we also need to make modes where mycelium uses the nodes as the "storage bases" for the machines that run the content most often so if you dont have a NAS then you use the storage of the machines in the fleet. otherwise the nas is where the storage is or you can set certain machines to act as the storage areas. … when that machine is offline, it needs to be able to recover somehow, so there needs to be redundancy. … with the most intelligence and simplicity without the user needing to think about much, or giving the user the ability to think about as much as they want.” Asked "may the always-on dedicated machines hand out, check and rebuild stored files between jobs, only while already awake, at background priority?": “yes”. Relayed by the storage operator: “mycelium job files shouldn't be on [the agents' host] to begin with ngl”.
- MY-73, 2026-12-07, on the orchestrator's six item 7 recommendations ([inventory](https://github.com/1kuna/mycelium/issues/2470#issuecomment-7456672689)): “i’ll go with your recs”.

</details>

### 11. Compute and token efficient
<a id="my-43"></a><a id="my-49"></a>

- Mycelium is compute and token efficient. Checkpoint status comes from the machine running the job, not a constant stream to the NAS. Mycelium's agents report on a state change, a fault or a needed decision, plus one final summary. (MY-43)
- Slimming choices are delegated to agents. Under that, the simulator, fleet viewer, Windows host bridge, managed Docker runner and per-release rollout scripts were retired. (MY-49)

<details><summary>Sources</summary>

- MY-43, 2026-11-10: “i want our program to be both compute and token efficient”. 2026-11-15: “shouldnt status come from the machine it runs on? not just constantly streamed to the nas for no reason?”
- MY-49, 2026-11-12: “the 5 slimming decisions do whatever is best idk”.

</details>

## Old numbers

Use the original `#my-NN` bookmarks to reach the current section. Retired numbers and earlier wording are in git history.
