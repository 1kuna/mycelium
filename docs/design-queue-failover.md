# The queue survives its own machine

Design for [#1176](https://github.com/1kuna/mycelium/issues/1176) and
[queue survival](DECISIONS.md#queue-and-files), 2026-12-24. It replaces the replicated queue
removed that day. [Build steps](#build-steps) says what is built. Everything
stays off until it's configured.

## Decision

Keep today's queue: one plain SQLite database with one writer. After each
commit, send the database pages it changed to two other machines through a
Raft log. Send no reply until two of the three machines have the commit on
disk. When the queue's machine dies, the other two elect a new one, which
already has the whole database and opens it.

In the prototype, with a 1.27 GB database, another machine took over 3.5 to
6.6 seconds after a kill, and a planned move paused the queue for about a
quarter of a second. A submission took 3 to 11 ms longer than today.

Since then a start also makes its working database from a proven copy
([item 4](#how-it-works)). For the same 1.27 GB that adds about half a second to
a planned move on one machine. It adds about 6.5 s to a start on another, where
the system lets little unwritten data pile up. In the latest trial, at 1.9 GB on
a file system that can't clone files, a kill paused the queue for 10.5 to 13 s.
All members ran on one computer. This version hasn't been tested on separate
computers or during heavy disk writes, so expect it to take longer there.

## What it gives

| Question | Answer |
| --- | --- |
| Who takes over, and when | The other members notice 2 s of silence, then vote. The member with the newest log wins. Nobody has to act. |
| Can two queues decide | No. A decision counts only once a majority holds it, and two majorities always share a machine. Before any reply, including a read, the queue confirms that it still leads. An old queue that comes back can't get that, says nothing, and rejoins as a standby. |
| What can be lost | Nothing that was confirmed, as long as a majority of members keep their disks. Work that was never confirmed may vanish, and its sender resends it. |
| Everyone loses power at once | Every confirmed decision was synced on a majority, so the queue resumes when two of three are back. |
| Workers during a takeover | They keep running and retry. A queue that has just opened already gives every machine a fresh contact window, so nobody is declared lost. |
| Planned restart or update | The queue finishes what it has sent, hands over to a member that's up to date, then restarts. |
| Setup | None. The queue picks its members (below). |

### How many machines

| Machines | What happens |
| --- | --- |
| 1 | Works alone, as today. |
| 2 | The second holds a full copy but has no vote, so **the queue stops when its home does** and carries on when it's back. Neither machine can tell a dead partner from a cut cable, and guessing could make two queues. If the home's disk is lost, its owner [starts a new queue from the copy](operations.md#run-the-queue-on-more-than-one-machine). If the copy's machine dies instead, the queue carries on alone. |
| 3 or more | Three voters. One can die and the queue carries on by itself. |

A third small machine that's always on gives a two-computer fleet automatic
takeover. A file on a NAS isn't a safe replacement for that vote.

The queue picks its members from machines that are on and have disk room, those
that lend storage first. It never picks one someone works on, or a Windows PC.
An owner can [rule a machine out](scheduling.md), and then it's never a member.
When a member has been gone for ten minutes, another gets a copy first and then
the vote.

The machine where the queue began is its home. When it's back and has been up
to date for a minute, the queue moves back there, because the file store is
there. It has to have room for the queue first. After a move that failed, the
next one waits twice as long.

Every change of the voters asks first whether most of those who stay were heard
in the last few seconds. So no change stops a queue that a majority could keep
running. Of two members that are left, the home keeps its vote, and gets it back
if it lost it while its disk hung. Before a machine gets a vote or the queue
moves to it, its copy must be the leader's: each tells a checksum of its whole
copy as of its last entry.

A member whose copy differs, or that finds a damaged page in it, gets a new one.
It keeps its vote until the leader has taken that away: of two voters, a leader
that loses one has no majority, and couldn't send a copy. From the moment it
knows, also after a restart, it hands the lead on whenever it gets it. If every
machine has just started, the elected one can't know yet whether its copy is
right. It hands the lead on once, unless it ran the queue last. So a machine
whose disk was put back to an older state doesn't win over the one that has
everything.

**A machine may use its name, and vote, only if it can prove that its log holds all
it ever confirmed and every vote it gave.** If it can't, a member takes a new name
and a new copy from the machine that runs the queue. If no other machine runs it, or
at a home that nobody replaced, it stops and
[says what to do](operations.md#run-the-queue-on-more-than-one-machine).

The proof is `standby.proof`, one small file beside the `standby/` folder. Every
change of the log, a vote as much as an entry, counts one up. It writes the count,
the last entry and a checksum of the votes into the log, then syncs the same record
to that file, and only then does the change count as made. Raft answers another
machine after that, so nothing anyone heard of is missing from the proof. An
ordinary crash can only leave the file one change behind the log, which is fine. A
write cut short harms one of the file's two slots, and the other is whole. A log
that is behind the file, or isn't what its own record says, has lost something. A
missing file proves nothing. A log from a version without the file gets one at the
first start.

**If a write of the log, the proof or the copy fails, the process ends.** Raft doesn't
expect that: it would go on with entries that aren't here, or without some that are.
The next start sorts it out as after a crash, and until then the other members go on
without this machine. A received copy is put in place before the log it replaces is
dropped, so a full disk never costs both. Only what nothing relies on may fail and
go on. A new starting point is one, since the log then keeps what it would have
dropped.

A machine that begins anew has the address of the member it was. The others still ask
there and take its answers for that member's. Two rules make that safe:

- It gives no vote until the log it received names it as a member. Before that it
  could elect a machine that lacks what it had helped to confirm.
- It follows no leader until the queue has told it a term that a majority confirmed
  without it, and then none from an earlier term. A leader that was frozen could
  otherwise take its answers for a majority, after another one had won with the old
  member's vote.

So a member that lost its log counts as off until the others have answered it. If
one of them is off as well, the queue stops at once, and goes on by itself when that
one is back. It has to: the member could have helped that one to lead, and no longer
knows.

A queue confirms that it leads by asking the other voters after each request came
in. Raft has a call for that, which isn't used: it also counts members without a
vote, and a late answer to an earlier question.

Each change of the members is also written to the file `members`, and each start
writes it if it lacks one. A home that loses
its log finds the others with it, even if its copy is from before they joined.

Raft tells the candidates of a term apart by the address that each gives for itself,
not by its ID, and gives a second vote to one that it takes for the first. An
installed member listens at every address of its machine, so all of them would give
the same. Each gives its name instead, which is never used again. Two members that
still give the address could both win one term.

The machine's name is in the log too, so it's proven with the rest. The file `id`
only repeats it for an older release, and is written again if it's lost. A home
never deletes a copy unless the same queue runs elsewhere at that moment.

So a member whose copy is gone or damaged still votes if its log is proven. The log
also notes where the copy begins and who the members were. With two voters left the
other one gets the queue, and sends it a new copy. If that member can't prove its
log, the other one
[waits for the owner](operations.md#run-the-queue-on-more-than-one-machine).

Only one thing goes unseen: the proof put back to an earlier state together with the
log, as when the whole disk is put back.

A machine whose clock most others disagree with is never a member,
since deadlines would pass at once if the queue ran there.

## How it works

1. A decision commits to SQLite on the leader. The changed pages are read back
   from SQLite's own write-ahead log and appended to the Raft log. The writer
   doesn't wait for the network, so the next decision can start.
2. The reply waits at one door in front of the HTTP handler until a majority
   has synced everything decided so far. Commits that arrive together share a
   sync.
3. Standbys write the pages into their copy in log order. Writing a page twice
   does no harm, so after a power cut a member replays from its last synced
   point.
4. The leader writes such a copy too. SQLite never opens it. At each start the
   leader makes a new working database from it, in a new folder, and removes the
   last one. Nothing leads other programs to that database: `myce queue read`
   and `myce queue copy` look into the queue instead. The leader keeps SQLite's
   write lock from one decision to the next. SQLite gives it up for a moment as
   a decision is committed. The leader takes it again before it reads the pages
   to ship, and asks SQLite whether another program committed meanwhile. If so,
   it ends before it ships or confirms the commit, and the change is dropped.
   The same goes for a change made before the leader first has the lock: the
   new database must still be exactly as the leader made it.
   A leader that loses its place exits, drops what was never confirmed, and
   comes back as a standby.
5. A member keeps a checksum of every page and saves them with its synced point.
   Log entries carry one too. A leader proves every page while it makes its
   working database, and a standby reads its copy once a day. A file that isn't
   what the log left stops the start with a message that names it.
6. A new member, or one away too long, gets a copy of the live file and then
   the log from there. Pages in that file can be newer than where that log
   begins, and what follows writes them again. So a leader that just restarted
   sends one too, before it knows how much of its own log is confirmed: the
   receiver may be the one it needs for that.
7. A large commit goes through the log in 4 MB pieces. A standby writes none of
   it before it has the last one. If the leader dies halfway, the next leader's
   first entry makes everyone drop the pieces.
8. Once a second, the leader creates, syncs and removes a small file. If the
   disk refuses it, or takes over 5 s, the queue ends there and another machine
   takes over. Without this, a leader with a stuck disk would still be heard,
   and nobody would replace it. The rule for the time before that is the same:
   whoever leads has to get on, and answer as the queue, within 30 seconds of its
   last progress, or it ends. Each time that happens it gets twice as long the
   next time, and for a while it hands the lead on if it wins the vote again. It
   also does that if it lacks the key to the copies. A machine that hands the
   lead on, or loses it before it answers as the queue, stands by again without a
   restart: the next leader may need its vote, and the key it has in memory.
9. A process claims the queue's folder before it changes any file there, so a
   second one started by mistake is refused and does no harm.
10. The queue lives in `standby/` beside its log, and `queue.db` is a link
    that leads nowhere. A release that doesn't know the log refuses to start. If
    it opened the file, both it and the log could hold confirmed decisions the
    other lacks, and no later start could keep both.

Two things leave the queue without passing the HTTP door, so they wait for the
majority themselves:

- **Notices, deletions and backups.** Before a completion hook, a health hook, a
  file deletion or a backup, the leader confirms everything decided so far. If
  another machine leads by then, nothing is sent or removed.
- **Files.** The log holds the queue's database, not job outputs. The queue
  answers a result, save or submission once the files it names would outlive
  this machine: the NAS has them, or a worker that lends storage keeps them.
  The worker that made them usually counts, so nothing is sent twice. These
  files go to the NAS at full speed, ahead of the ordinary copying. After 20 s
  the caller is told to ask again, and it does so by itself.

A decision goes ahead with one copy of a file once no second place can take it
now. For the NAS and for each machine that may keep the file, one of these has
to hold:

- there is no such place, or it has no room for the file
- it failed at the file again and again for 30 s
- it failed at more than one file for 30 s and got none done, or four copies hang
  on the NAS
- the file's own copy moved no byte to or from the NAS for 30 s

Each decision also has its own time limit: 15 minutes, plus a second for each
10 MiB of its files. Nothing restarts it. When it's up, the decision goes ahead
with the copies there are. So a NAS or machine that works but can't keep up
delays a result by that long and no longer.

Either way the second copy is still made, and `myce health` counts the
decisions that went ahead with one copy, also while the NAS is away.

The queue keeps one record for the NAS and one for each machine. Every failure
there adds to it, and only a finished copy clears it. While such a place holds
no decision up, it's still tried.

One failure, a place in line, or a machine the queue hasn't heard from since it
started show nothing, so the decision waits. In line, the decision with the least
to copy goes first, and every fourth turn goes to the file that waited longest.
Files over 1 GiB use at most two of the NAS's four copies at once, and one of a
machine's two. So a small result doesn't wait behind a huge submission.

If only one other machine has the file, the queue fetches it back before it goes
ahead. These fetches keep the same order, and at most two of four are over 1 GiB.

The queue's own copy can be the bad one. The queue decides that by reading it:
wrong bytes count at once, and a read error after 30 s. If no good copy is left,
the decision is refused with `file_store_busy`, and the sender uploads the file
again, which replaces the damaged bytes. If the sender is a pipeline stage, which
has deleted its files by then, the item runs again.

A download of wrong bytes with no other copy fails at once with `file_damaged`.
After a read error it's tried again, because a disk may recover. Before a decision
goes ahead with only the queue's copy, that copy is read, unless the decision's
files are over 1 GiB together and no machine failed to fetch it.

**Between machines.** Members talk over TLS with the queue's own certificate,
which each of them holds and checks. The connection also names the group they
belong to, which is made up at random when the setting is turned on. So a machine
that still has a queue from before, or from another copy, can't connect. A machine becomes a member through its
worker: it asks the queue every ten seconds, and the answer carries what it
needs. Nobody sets anything up there.

**Finding the queue.** Each reply lists the addresses of all members. Workers
and commands remember them and try them all when one doesn't answer. Only a
finished TLS handshake counts as an answer, because the system takes connections
for a process that hangs. Local
programs on a member reach the queue at the same local address as before.

**What a member takes in.** While the queue runs away from home, new files and
feedback reports land there. Files count as confirmed by the same rule as at
home. Files whose owner doesn't allow that machine stay there only until the
NAS has a copy that was read back. If the NAS can't be reached either, such work is
refused with `file_stays_home` before it is decided, and an upload that came with it
is deleted within minutes. A job without files still goes in, and a finished one's
worker keeps the result and asks again until home or the NAS is back. Other work
goes on.

As soon as another machine runs the queue, the member sends it what it took in and
deletes that, with damaged files and uploads that never ended. The queue's home
takes everything. If yet another member runs the queue, it takes the files and
wheels that their owners let it keep. The others stay where they are until home is
back, or the NAS has a copy that was read back and is still that file. A file that
no job has named yet stays too, because nobody knows whose it is. The member asks every minute.

**Data that may not be stored elsewhere.** An owner can say
[where a project's files are kept](scheduling.md). Second copies then go only
to the machines named, and to the queue's own NAS. Without such a rule, files of
production jobs go only to the NAS. Files of jobs with `worker_data: ephemeral`
always do.

The copied database holds those jobs' records too, so **every page of it is
encrypted**: rows, indexes, and the pages that deleted rows leave behind. A page is
the same bytes in the database, in SQLite's write-ahead log, in the members' log
and on the network. It's encrypted once, where the queue runs, on its way to the
disk ([`sealed.go`](../v7/store/sealed.go)). There is no list of private fields to
keep up to date, and a project that becomes private later was never readable.

The pages use AES-256 in XTS mode, as disk encryption does. The page's number is
part of it, so a page can't be moved to another place. An old version of a page,
put back in the same place, would decrypt; the page checksums that the members
agree on find that. The same content on the same page gives the same bytes, so
who has two versions of a page can see which 16-byte pieces of it changed, and
not what they say. These stay readable:

| What | Why |
| --- | --- |
| The key's ID and the page size, in the file's first 32 bytes | To find the key, and to refuse a wrong one before anything is written |
| The number of pages and of changes, there too | SQLite reads them there before it has a page |
| Which page numbers a commit changed, how many, and their checksums | The members apply and check pages without the key |
| Terms, positions, times and the members' names and addresses, in `log.db`, `base` and `standby.proof` | The members agree by these |
| `settings.json`: rebuild and retention settings, the allowed receiver addresses and the NAS folder | A member needs them to start as the queue, before it reaches the queue |
| Checksums of each page before encryption, in SQLite's write-ahead log on a machine that runs the queue or did last | SQLite computes them. They're no key to unknown text, but can confirm a guess of a whole page. They aren't sent to other members |
| Uploads, wheels and feedback taken in while a member runs the queue | They're plain files, as at home, until home, the NAS or a member that may keep them has them |
| The service's own log: IDs of jobs, machine names, hashes of files, sizes | To find out what went wrong |
| The fleet token and the joining identity | Without them it can't become the queue. The runbook says [when to replace them](operations.md#run-the-queue-on-more-than-one-machine) |

Encrypted pages don't compress, so what is sent is larger: 59 KB for each entry
instead of 23 KB. The database keeps its size. Decrypting costs little: 4–10% of
the new leader's CPU time in the 20 s around a [takeover](#takeover). Turning the
setting on took 33–40 s at 4.1 GB and 10 s at 1.5 GB, and turning it off 21 s and 8 s.

The key is stored in two places only: beside the database at the queue's home,
and in the NAS folder of its files. The database names the key it needs, so a
wrong one is never used and never replaces the right one. The other members get
it from the queue over TLS while they belong to the group, and keep it in memory.
The machine that runs the queue sends it in answer to their reports, and trusts
the fleet's credentials there. Removing a machine doesn't change the key: one that
kept it can read later copies too, if it gets hold of them.
If all members restart at once, one without the key can win the vote. It
hands the queue to a member that has the key, or waits until it can read it
from the NAS or the home is back. A home that is up but doesn't run the queue also
gives the key to a member, over the link that only they can open. That needs
its list of them, from its log or `base`. All members show the same identity
there, and one that was removed still has it. So the one that asks says which
member it is and must ask from that member's address. Home, which may have been
away when a machine was removed, then asks the others who has a vote. The newest
list must name the one that asks, and most of the voters in it must have that
list. Another machine must have it too, which can be home itself, with or without
a vote. A home that can't take part has no list to compare and does without that.
This stops a removed machine that runs this program on an intact disk. It doesn't
stop one whose owner makes it lie: about its ID from a member's address, about its
list while home's is outdated or gone, or together with another removed one. When
home's log is gone, one such machine is enough, even if honest members disagree.
That takes an identity per member
([#4776](https://github.com/1kuna/mycelium/issues/4776)). Nor does it stop an
honest machine whose disk was put back to an earlier state, if home's list is as
old and home doesn't know the newer members. Without a NAS, lose the home, or both of
those files there, and restart both others, and they wait for the owner, who has
the key at home or kept a copy.

The state lives on several fleet machines and no two can
start the same attempt. It differs in one way: members hold the whole
database instead of a share of it.

## Approaches compared

| Approach | Loses a confirmed decision | Two queues possible | Takes over by itself | Normal cost | Verdict |
| --- | --- | --- | --- | --- | --- |
| **SQLite pages through Raft** | No | No | Yes, [within half a minute](#takeover) | One sync on a second machine | Recommended |
| SQLite log to a warm standby, with a lease | Up to the shipping delay, unless replies wait for the standby | Yes, if clocks drift or a machine freezes past its lease, unless a third party votes | Only with a third party | Same once replies wait | Making it safe rebuilds Raft by hand |
| Repair the earlier replicated queue | No | No | Yes | Every lookup walks hashed pages | Its storage was the slow part. Without that, it becomes the first row |
| [Litestream](https://litestream.io/tips/) (Apache-2.0) | About 1 s by default | It doesn't decide who leads | No | None | Good backup, not takeover |
| [LiteFS](https://fly.io/docs/litefs/how-it-works/) (Apache-2.0) | Yes, it copies asynchronously | Lease through a Consul server | Yes, about 10 s | FUSE, Linux only | Repository archived |
| [rqlite](https://rqlite.io/docs/guides/performance/) (MIT) | No | No | Yes | A separate database server | Takes SQL statements. The queue's transactions read, decide in Go, then write |
| [dqlite](https://github.com/canonical/dqlite) (LGPL-3.0 with an exception) | No | No | Yes | C library, Linux only | Macs can't be members |

The voting comes from [hashicorp/raft](https://github.com/hashicorp/raft) 1.8.0
(MPL-2.0). Its log is a SQLite file of its own, so the queue needs no second
storage engine.

### Where the log is kept

Three stores took the same test: 60 power cuts under constant writes, with torn
blocks, 15 of them after the disk had filled up. After each cut, everything
confirmed had to be there and nothing trimmed could come back.

| Store | Cuts, bad | Median / 99th percentile write, two runs | Notes |
| --- | --- | --- | --- |
| **SQLite** | 330, 0 | 4.1 / 8.2 and 4.2 / 8.0 ms | Chosen. Already shipped, and syncs through to the disk on macOS |
| [raft-wal](https://github.com/hashicorp/raft-wal) 0.5.0 | 60, 0 | 3.9 / 7.5 and 4.0 / 5.8 ms | Still returns trimmed entries until it is reopened |
| [raft-boltdb](https://github.com/hashicorp/raft-boltdb) 2.4.2 | 60, 0 | 4.0 / 10 and 4.0 / 28 ms | A second storage engine, with slower outliers |

The raft-wal flaw was
[reported upstream](https://github.com/hashicorp/raft-wal/pull/71) with a fix
that wasn't merged. According to that report, it can keep a returning machine
from ever catching up. We reproduced the trimmed entries, not the stuck machine.

## Why the earlier version was slow

The storage format was the main cause, not the voting. The earlier version kept
state in hashed pages inside SQLite.

- A live CPU profile put 51% of the queue's CPU in reading, hashing and
  decoding those pages for each lookup.
- It stayed slow after the split was switched off and one writer remained.
- A rehearsal on a full-size copy, with one writer before and after, moved from
  that format to plain SQLite. Check-ins went from 1,186 to 2 ms, submissions
  from 2,657 to 8 ms, and status from 960 to 41 ms.

How much the voting itself cost that day is unknown. It ran split for about
three minutes and nobody measured it.

## Measured

### Normal speed

Generated 1.27 GB database, 5,600 jobs, 20 workers checking in every second,
five submissions a second, the real queue, planner and API. Runs alternated on
one machine:

| Median / 99th percentile, ms | Today, run 1 | With standbys, run 1 | Today, run 2 | With standbys, run 2 |
| --- | --- | --- | --- | --- |
| Check-in | 0.6 / 19 | 1.0 / 34 | 0.6 / 18 | 0.9 / 18 |
| Submit | 10 / 29 | 21 / 36 | 9 / 22 | 13 / 20 |
| Result | 11 / 33 | 21 / 38 | 10 / 23 | 12 / 21 |
| Status | 20 / 26 | 21 / 46 | 19 / 21 | 20 / 29 |

With 5 ms added in each direction, as on poor Wi-Fi, medians were 16 ms for a
check-in, 28 ms to submit, 30 ms for a result and 69 ms for status. The queue
sent about 18 entries a second, 66 KB each and 26 KB compressed. That was before
the pages were encrypted. Now about 20 entries of 59 KB go to each standby every
second, 1.2 MB.

All three members ran on one computer and shared its disk. That makes the disk
part worse than real and the network part better.

### Takeover

| At 1.27 GB | Longest time without a confirmed submission |
| --- | --- |
| Leader killed, 12 times | 3.5–6.6 s |
| Planned move, 12 times | 0.24–0.30 s |
| Copying the database to a new member | 0.7–2.3 s on one computer |

Two seconds of that is waiting to be sure. A shorter silence would take over
sooner, but a busy machine could then lose its place for no reason.

Those figures are the prototype's. The product now makes a new working database
before it leads, which means writing the whole queue once. With three members on
one busy computer and its one disk:

| At 1.27 GB | Longest time without a confirmed submission |
| --- | --- |
| Leader killed, 6 times | 14.2–28.0 s |
| Planned move, 6 times | 7.0–11.1 s |
| Turning the log on | 108 s, once |

On a fast disk, or a file system that can clone a file, it's a few seconds. All
three members again ran on one computer:

| At 1.27 GB | Linux, fast disk without cloning | Small Mac, which clones |
| --- | --- | --- |
| Leader killed | 5.0–5.8 s, 3 times | 2.9–5.5 s, 6 times |
| Planned move | 1.3–1.9 s, 3 times | 0.5–0.6 s, 3 times |
| Turning the log on | 36 s | |

Encrypted, with 19,370 jobs and all three members on one computer, the time went
here:

| | Linux, busy disk, 4.1 GB | The same, 1.9 GB | Small Mac, 4.1 GB | Small Mac, 1.9 GB |
| --- | --- | --- | --- | --- |
| Elected, until it has every entry and the key | Under 0.1 s | 0.01–1.1 s | Under 0.1 s | Under 0.1 s |
| Making the working database | 7.4–14.4 s | 1.4–8.8 s | 1.2–1.6 s | 0.6–0.9 s |
| Opening it | 0.02–0.06 s | 0.02–0.05 s | 0.02–0.05 s | 0.01–0.03 s |
| **Longest time without a confirmed submission**, leader killed | 13–21 s | 8.0–8.6 s | 5.9–6.7 s | 5.5–6.8 s |
| The same, planned move | 6.6–19 s | 5.1–10.7 s | 2.0–2.6 s | 0.8–0.9 s |

So nearly all of what a takeover adds to the vote is one write of the whole file.
A CPU profile shows about 2 s of work in the 12 s that it took at 4.1 GB. The
rest is waiting for the disk, since every 32 MB are synced before the next, so
that the log's own syncs aren't held up. A Mac clones the file and only reads
it. What a start loads into memory hardly counts: it reads only unfinished jobs.
The full check of the database used to begin right after a takeover, and doubled
the new leader's CPU time in those 20 s. Every page was just proven, so it now waits
10 minutes. That didn't make the takeover itself shorter.

The time therefore grows with the file and shrinks with a faster disk. Storing
each set of environment files once halves the file. Do that before another
machine may take over. On three machines each has a disk of its own, so this has
to be measured there, and during heavy disk writes. Neither is done yet for this
version.
In the latest one, again on one computer whose file system can't clone files, a
kill at 1.9 GB paused the queue for 10.5 to 13 s and a planned move for 5.3 to
7.9 s. Don't have a standby prepare that database before it's elected: one that
did served an outdated page over a confirmed decision.

### Power cuts and splits

Each member had its own network and a disk that, on a power cut, throws away a
random part of whatever wasn't synced. Twelve kinds of fault: cuts of the
leader, a standby, two members or all three; one-way and full splits; an
unplugged, frozen or returning leader; planned moves, and cuts during them.
After each fault, every confirmed job and result was checked against the queue.
At the end the standbys' files had to match byte for byte and pass a full
database check.

| Batch | Faults | Lost, doubled or contradicted | Longest pause |
| --- | --- | --- | --- |
| All twelve kinds, 0.2 ms between members | 48 | 0 | 6.7 s |
| All twelve kinds, 25 ms between members | 72 | 0 | 9.8 s |
| A machine away long enough to need a new copy, and leader cuts | 3 | 0 | 5.3 s |

Those 123 faults ran on the final version. Every standby file matched.
Earlier runs, before the marker fix below, also lost nothing, but their pauses
were longer.

The figures so far come from the prototype. The product's code then took all
twelve kinds twice, 24 faults, with nothing lost and a longest pause of 7.7 s.
Six rounds with a full or stuck leader disk lost nothing either, with pauses of
3.5 to 10.3 s. That run hit its time limit before the final file comparison.

Its speed on the same database, medians of two runs:

| Milliseconds | Without the log | With it |
| --- | --- | --- |
| Check-in | 0.9 | 1.4 |
| Submit | 7–8 | 20 |
| Result | 7 | 12 |
| Status | 33–35 | 33–35 |

Later runs of the same code, on the 1.27 GB database:

| Faults | Members | Lost, doubled or contradicted | Longest pause |
| --- | --- | --- | --- |
| Leader cut, full disk, cut while full; 6 | 1 | 0 | 10.6 s |
| Leader cut, all cut, standby away, stuck disk, full disk; 5 | 3 | 0 | 16.3 s |

On a small database, another 11 faults with one member and 16 with three also
lost nothing. With one member nobody takes over, so a stuck disk stops the queue
for as long as it is stuck. After the runs with one member, the log was turned
off and the plain database held every confirmed job.

Speed on one computer, medians of two runs each:

| Milliseconds | Without the log | With it, alone | With two standbys |
| --- | --- | --- | --- |
| Check-in | 1.4 | 1.8 | 6.8 |
| Submit | 7.5 | 13.4 | 22.5 |
| Result | 7.0 | 7.5 | 16.3 |
| Status | 57 | 54 | 53 |

The [proof of the log](#how-many-machines) came after these figures and adds one more sync to
each change. With three members on one computer, a submission took about 10 to 30 ms
longer, with the disk of a busy Linux machine and on a small Mac. Takeovers took as
long as before.

Three deliberately broken versions show that the test can see these failures.
Replying before the majority had the decision lost confirmed jobs. Skipping the
lead check let a thawed old leader answer. A disk that lied about syncing
corrupted the log. At first the test missed two of them, so it now adds 25 ms
between members to make cuts land on unfinished decisions.

The cuts also found a flaw in the queue as it was. It wrote its `.myce-format`
marker without syncing it. A power cut soon after could leave the marker empty,
and the queue then refused to start. Each new leader hit this in turn, and the
group kept electing for over a minute. #4057 fixed it.

The members of the lab first skipped the product's own joining and reports, and
two reviews then found faults there that the lab had missed. Now they join,
report and leave as real ones do. It also hangs a disk during the copy, starts the
home before its network, rules a member out while another is down, and cuts each
link one way.

## Not proven

- Real machines, real power cuts, a Mac as a member, or real Wi-Fi. Members ran
  on one Linux computer.
- Clocks that are wrong by the same amount on most machines: they outvote the
  right one. What is deleted by age then goes by their clock too, unless the
  queue's home disagrees and no more than one other machine agrees.
- Files waiting for a real NAS under real load. The tests use local folders.
- Installing a member beside a live queue on real machines. The tests run three
  members on one computer.
- Days of running, and upgrades between versions.

## Build steps

| Step | State | What it proves |
| --- | --- | --- |
| 1. Sync the folder marker | Merged (#4057) | A power cut can't keep the queue from starting |
| 2. Remove the old replicated queue and its storage format | Merged first | Existing behaviour holds without it |
| 3. Ship pages through the log, with no other members | `"standbys": true` in the queue's `config.json` | Same answers as before, and a clean restart after a cut. Removing the line folds the log back into a plain database |
| 4. Make hooks, deletions, backups and file confirmation wait | Part of the same setting | Nothing leaves the queue that a takeover could undo |
| 5. Add encrypted member traffic and copies, member choice and client addressing | Part of the same setting | Machines agree with no setup |
| 6. Run the fault test on three real machines, a Mac among them, with a generated database | | Takeover and speed on real disks and networks |
| 7. Copy the live queue to one standby, which can't take over, and watch the delay | `queue.never` in the policy, for all others | Normal speed in real use |
| 8. Allow a third machine, make a planned move, then pull the plug | | The goal |

## Code removed

The earlier replicated queue and its storage format went first, about 43,000
lines of `v7` without tests. The live queue had already moved to a plain
database, so nothing ran it. The last release before the removal has the tag
`replicated-queue-last`. It can still
[read and move an old database](operations.md#open-a-queue-from-before-the-plain-database).

The new code is `v7/standby`, `ship.go` and `seal.go` in `v7/store`, and parts of
`v7/dev` and `v7/install`. It reuses none of the old code.

## The fault test

`v7/standby/lab` runs queue members on one Linux host with user namespaces
and FUSE for `cuts`. Use the saved entries to run the lab with synthetic data and
discard its scratch files afterward.

- `myce run --summary --entry mycelium-lab-failover-cuts` runs one cut in a
  size-limited tmpfs. To select a different case or dataset, append
  `-- JOBS FILES ROUNDS ONLY [RATE]`.
- `myce run --summary --entry mycelium-lab-failover-namespace` checks restart
  while the home queue has no vote.
- `myce run --summary --entry mycelium-lab-failover-bench -- bench -modes standby -for 20s`
  measures submission gaps with the larger synthetic database.

`bench` reports the longest gap between confirmed submissions. Its synthetic
workers receive start instructions without launching commands. `cuts` checks
acknowledged work through simulated faults. Its FUSE sync tracks which writes to
keep across a simulated cut, and its write stall also stalls the health probe.
Time to command start needs a real worker. To measure that time under disk
contention, and to count physical writes per member, use separate machines.

In `cuts`, `LAB_BREAK=door` sends replies without waiting, and `LAB_BREAK=disk`
pretends to sync without recording it. Both are controls that should fail.
`LAB_DELAY=25ms` and `LAB_PROBERS=6` increase network delay and probe traffic.
