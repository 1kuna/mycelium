# Decisions

The maintainer’s words are in quotes. The [design](design-proposal.md) describes how Mycelium works.

## Reliability first

- 2026-12-22 · Top priority. “what I mean by reliability is, yes, the stability, but also like actually filling up machines that are capable of doing the work”. This goes “along with making all the cool features”.
- 2026-11-12 · “mycelium isn't trying to create new work out of thin air. it's just a queue that keeps stuff running. … whenever a job finishes the results are sent to the agent that started them”
- 2026-11-24 and 2026-11-29 · “mycelium is meant for anyone to run anything anywhere” and “i just want to be able to put my machines into a compute cluster and take them out whenever i want to.”
- 2026-12-23 · Work [can continue on another computer](https://github.com/1kuna/mycelium/issues/3969) and [finished work isn’t repeated](https://github.com/1kuna/mycelium/issues/3970). On both proposals, “save it so you can make sure we work on that till it’s done and fully functioning”.

## Jobs and placement

- 2026-12-27 · Give just the command. “And mycelium figures it out unless they need to specifically specify something.” “make mycelium adaptable, while keeping it token efficient, and not having to bloat the context”
- 2026-11-12 · Jobs and production approvals name requirements. “something like just naming what it needs. mac, cuda, arm, x86, whatever. … definitely not naming specific boxes absolutely not.”
- 2026-12-19 · “portable execution is a core feature i'd want.” On variants, 2026-10-31, “whatever can simplify mycelium to handle all the work so agents don’t necessarily need to. and so things can run on as many machines as possible.”
- 2026-11-02 · “picking the system, cards, amount of cards to use, when to transfer jobs, etc. is all on mycelium to figure out.”
- 2026-11-12 · “don't let gpu work fall back to cpu by default but i think we should make a config for the job that allows agents to say they're ok with that”
- 2026-12-09 · “jobs should definitely squeeze onto one card when possible” and “either shard across both cards for a model big enough or put jobs on separate cards where it makes sense.”
- 2026-11-05 and 2026-12-14 · “it needs to be smart and dynamic rather than hardcoded”. On job size, “there shouldnt be a limit for jobs that doesnt even make sense”.

## Priority and production

- 2026-12-15 · Per job, across projects. “i want some things to run immediately but queue up things that i may want to run when the machines are quiet and nothing important is waiting.”
- 2026-12-02 · “lower ranked tasks do not run before higher ranked ones unless concurrent space is available and no other higher ranked tasks are remaining.”
- 2026-11-12 and 2026-11-16 · GPU priority covers “only the gpu not the whole machine.” For production, “we can pause other projects or move them to other machines” so production can start immediately. Lower-ranked work never displaces production.
- 2026-11-26 · Under [memory pressure](v7/memory-model.md), any tier may be stopped immediately if the attempt exceeds its expected peak while the host is inside its memory reserve. The [critical update exception](#development-and-releases) also applies.
- 2026-12-24 · On interrupting lower priority work, “I thought we saved work at every step, and that was how it would continue on other machines.” Warn submitters about the risk of running without saves (2026-11-23).
- 2026-12-09 and 2026-12-11 · “yes add an interactive tier” for live models. Approved preemption only by production or higher rank, with full grace to finish the request.

## Job results

- 2026-12-09 · When the submitter must act, “why would it pause instead of saying there's an error and to resubmit?” “mycelium should do all the checks it can and send all the possible things to fix in a single message”
- 2026-12-22 · “i want the agent to know in the most token efficient way to know when the entire job has finished, failed, or failed due to a stall not a queue backup.” On stall detection, “no hardcoded limits”.

## Machines

- 2026-11-11 · Keep background services on the services machine. “everything else should just be, like, an on demand node.” The agents’ workstation has “harsher limits”.
- 2026-12-24 · On the agents’ workstation, “keep whatever NEEDS to run on this mac here and offload whatever else possible to mycelium”. Fleet policy puts only production jobs there.
- 2026-12-02 and 2026-12-03 · Personal machines lend by switch, “off by default”. While on, “keep it running even if im using it.”
- 2026-11-26 · Keep about 40 GiB free on every fleet machine. “the floor is not only for the agents machine”. Keep the owner’s CUDA memory reserve (2026-11-12), “let’s do 4gb”.

## Queue and files

- 2026-10-27 · Jobs never inherit `MYCE_TOKEN` or see the fleet token. Same-user jobs need a kernel boundary. See [native isolation](native-isolation.md).

- 2026-12-12 · Share the queue. “sort of transactional, so there's no collisions... if one machine goes down, it doesn't take down that part of the queue”
- 2026-12-13 · “if you dont have a NAS then you use the storage of the machines in the fleet. otherwise the nas is where the storage is or you can set certain machines to act as the storage areas.” “when that machine is offline, it needs to be able to recover somehow, so there needs to be redundancy.” Background file service and repair were approved only on already awake dedicated machines.
- 2026-12-13 · Keep job data on the agents’ workstation only while an attempt runs.
- 2026-11-08 · “files should transfer to the machines it's being processed on from the nas”. For checkpoint status, 2026-11-15, “shouldnt status come from the machine it runs on?”
- 2026-11-11 and 2026-11-26 · “keep finished job files for 3 days” and “lets just exclude mycelium's job file folder from the recycle bin”. For queue records, 2026-12-14, “7 days is fine unless we need to use those records for learning.”

[Project permissions](operations.md#customer-data) govern where customer data may be processed and where redundant files and queue copies may be stored.

## Local models

- 2026-12-13 · Serve models on demand “in the most optimized manner for any request and on any system it can fit on basically”. Use an established harness. “The local model should have the same capabilities and knowledge of the same capabilities that the cloud models have.”
- 2026-12-19 · Share inference because “it makes more sense than creating copies of the same thing.” On residency, 2026-12-13, “until we either need the space desperately and it’s not generating tokens or until a cooldown of inactivity like 2 hours or something maybe”.
- 2026-12-14 · “we should never set a reasoning budget. it should be unlimited. if its gonna compact then it'll compact based on the harness limits we set”
- 2026-12-22 · Tune recurring models, skipping one-offs, on “every machine that it can run on.” Use idle time “to figure out what the best inference parameters would be, and then set those.”

## Development and releases

- 2026-12-22 · “the way we test experimental stuff, it gets proven in a way before it's merged.” On uncommitted work, “mycelium should be able to run everything”. On trying new features, 2026-12-24, “you can enable the features that you added because we need to test them somehow.”
- 2026-12-13 · “after every few changes, or like before every big release, we do a review”. For safety-critical changes, the approved option on 2026-12-09 was independent review until no likely problems remain, with rare cases tracked separately.
- 2026-11-24 · “development should not depend on the fleet so we should instead just minimize those tests to the essentials.”
- 2026-12-08 · For coordinated contract changes, “switchover period happens at night and we don’t keep a backwards compatibility”. For rolling updates, support the previous release only (2026-11-10).
- 2026-10-27 and 2026-11-16 · One easy command updates every machine “without emptying them”. Running work continues through [signed updates](operations.md#deploy-a-v7-hotfix).
- 2026-12-09 · “1 release a day doesn't need to stay. i just didn't want us to run massive release tests or take down the system for updates”
- 2026-11-30 · Work until 8 a.m. Eastern on production mornings. “don't patch during a successful production run” (2026-11-03). Critical updates may still deploy during a run so other work doesn’t stall (2026-11-09). A critical update may stop work when it needs immediate deployment (2026-11-06).
- 2026-12-22 · Public repository and GitHub runners. “if they don’t charge for public repos then it’s fine to keep them on github”
- 2026-12-23 · “go with MIT for the license”.
