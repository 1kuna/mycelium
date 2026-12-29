# Decisions

The maintainer’s words are in quotes. The [design](design-proposal.md) describes how Mycelium works.

## Reliability first

- 2026-12-22 · Top priority. “what I mean by reliability is, yes, the stability, but also like actually filling up machines that are capable of doing the work”. This goes “along with making all the cool features”.
- 2026-11-12 · “mycelium isn't trying to create new work out of thin air. it's just a queue that keeps stuff running. … whenever a job finishes the results are sent to the agent that started them”
- 2026-12-29 · “mycelium is meant to be generalized since it's an open project so don't make it just specifically good on my machines as much as making it good in general. but simplifying while maintaining the goal is good.”
- 2026-12-29 · “I don't want to remove code that actually adds like a usable and good feature if we can just slim down the code that runs the feature.”

## Jobs and placement

- 2026-12-27 · Give just the command. “And mycelium figures it out unless they need to specifically specify something.”
- 2026-12-19 · “portable execution is a core feature i'd want.”
- 2026-11-12 · Jobs and production approvals name requirements. “something like just naming what it needs. mac, cuda, arm, x86, whatever. … definitely not naming specific boxes absolutely not.”
- 2026-11-12 · “don't let gpu work fall back to cpu by default but i think we should make a config for the job that allows agents to say they're ok with that”
- 2026-12-09 · “jobs should definitely squeeze onto one card when possible” and “either shard across both cards for a model big enough or put jobs on separate cards where it makes sense.”

## Priority and production

- 2026-12-15 · Per job, across projects. “i want some things to run immediately but queue up things that i may want to run when the machines are quiet and nothing important is waiting.”
- 2026-12-02 · “lower ranked tasks do not run before higher ranked ones unless concurrent space is available and no other higher ranked tasks are remaining.”
- 2026-12-09 and 2026-12-11 · “yes add an interactive tier” for live models. Approved preemption only by production or higher rank, with full grace to finish the request.

## Job results

- 2026-12-09 · When the submitter must act, “why would it pause instead of saying there's an error and to resubmit?” “mycelium should do all the checks it can and send all the possible things to fix in a single message”
- 2026-12-22 · “i want the agent to know in the most token efficient way to know when the entire job has finished, failed, or failed due to a stall not a queue backup.”

## Machines

- 2026-12-02 and 2026-12-03 · Personal machines lend by switch, “off by default”. While on, “keep it running even if im using it.”

## Queue and files

- 2026-12-12 · Share the queue. “sort of transactional, so there's no collisions... if one machine goes down, it doesn't take down that part of the queue”
- 2026-12-13 · “if you dont have a NAS then you use the storage of the machines in the fleet. otherwise the nas is where the storage is or you can set certain machines to act as the storage areas.” “when that machine is offline, it needs to be able to recover somehow, so there needs to be redundancy.”

[Project permissions](operations.md#customer-data) govern where customer data may be processed and where redundant files and queue copies may be stored.

## Local models

- 2026-12-19 · Share inference because “it makes more sense than creating copies of the same thing.” On residency, 2026-12-13, “until we either need the space desperately and it’s not generating tokens or until a cooldown of inactivity like 2 hours or something maybe”.
- 2026-12-14 · “we should never set a reasoning budget. it should be unlimited. if its gonna compact then it'll compact based on the harness limits we set”

## Development and releases

- 2026-12-26 · “lets cut adversarial reviews for things that arent risky.”
- 2026-11-24 · “development should not depend on the fleet so we should instead just minimize those tests to the essentials.”
- 2026-10-27 and 2026-11-16 · One easy command updates every machine “without emptying them”. Running work continues through [signed updates](operations.md#deploy-a-v7-hotfix).
- 2026-12-09 · “1 release a day doesn't need to stay. i just didn't want us to run massive release tests or take down the system for updates”
