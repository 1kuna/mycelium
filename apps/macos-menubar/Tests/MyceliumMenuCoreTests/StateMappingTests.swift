import Foundation
import Testing
@testable import MyceliumMenuCore

/// Fixtures are trimmed `myce status --json` and `myce host status` output
/// captured from `myce dev` (fake inventory). Variants change only the field
/// a state depends on, using the worker's real reason strings.
enum Fixture {
    static func data(_ name: String) throws -> Data {
        let url = try #require(Bundle.module.url(forResource: name, withExtension: "json", subdirectory: "Fixtures"))
        return try Data(contentsOf: url)
    }
    static func fleet() throws -> FleetStatus {
        try MyceJSON.decoder().decode(FleetStatus.self, from: data("status-one-running"))
    }
    static func host(_ name: String = "host-lending") throws -> HostStatus {
        try MyceJSON.decoder().decode(HostStatus.self, from: data(name))
    }
    static func unavailable(_ host: HostStatus, reason: String) -> HostStatus {
        var host = host
        for i in host.workers.indices {
            host.workers[i].machine.availability = .init(available: false, reason: reason)
        }
        return host
    }
}

@Suite("Decoding real CLI output")
struct DecodingTests {
    @Test func compactStatus() throws {
        let fleet = try Fixture.fleet()
        #expect(fleet.hyphas.map(\.id) == ["fake-1", "fake-2"])
        let job = try #require(fleet.jobs.first)
        #expect(job.name == "demo-train")
        #expect(job.project == "default")
        #expect(job.state == "running")
        #expect(job.machine == "fake-1")
        let since = try #require(job.since)
        #expect(abs(since.timeIntervalSince(try #require(MyceJSON.parseDate("2026-11-29T17:25:47.307581Z")))) < 0.000_01)
        #expect(fleet.local?.queue == "http://127.0.0.1:7331")
    }

    @Test func hostStatus() throws {
        let host = try Fixture.host()
        #expect(host.host == "dev-host")
        #expect(host.policy == .init(mode: "enabled"))
        #expect(host.workers.map(\.machine.id) == ["fake-1", "fake-2"])
        #expect(host.workers.allSatisfy { $0.fresh && !$0.machine.gone && $0.machine.availability?.available == true })
        let drained = try Fixture.host("host-drained-operator")
        #expect(drained.policy == .init(mode: "drained", reason: "x"))
    }

    @Test func toleratesMissingAndNullFields() throws {
        let fleet = try MyceJSON.decoder().decode(FleetStatus.self, from: Data(#"{"hyphas":[{"id":"a"}],"jobs":null}"#.utf8))
        #expect(fleet.hyphas == [.init(id: "a", availability: "", running: 0)])
        #expect(fleet.jobs.isEmpty)
        let host = try MyceJSON.decoder().decode(HostStatus.self, from: Data(#"{"workers":[{"machine":{"id":"m","capability_profile":null}}]}"#.utf8))
        #expect(host.policy.mode == "enabled")
        #expect(host.workers == [.init(fresh: false, machine: .init(id: "m"))])
    }

    @Test func goTimes() {
        #expect(MyceJSON.parseDate("0001-01-01T00:00:00Z") != nil)
        #expect(MyceJSON.parseDate("2026-11-29T12:25:47.307581-05:00") == MyceJSON.parseDate("2026-11-29T17:25:47.307581Z"))
        #expect(abs(MyceJSON.parseDate("2026-11-29T12:25:47.1-05:00")!.timeIntervalSince(MyceJSON.parseDate("2026-11-29T12:25:47-05:00")!) - 0.1) < 0.000_01)
        #expect(MyceJSON.parseDate("yesterday") == nil)
    }
}

@Suite("Mapping CLI output to what the owner sees")
struct MappingTests {
    @Test func lendingWithOneJob() throws {
        let s = LendingMapper.summary(fleet: try Fixture.fleet(), host: try Fixture.host(), hostSource: .installed)
        #expect(s.state == .lending(running: 1))
        #expect(s.jobs == [LentJob(id: "5ed35e2790a9a35ca4438d4187400d47", name: "demo-train", project: "default", phase: .running, since: MyceJSON.parseDate("2026-11-29T17:25:47.307581Z"))])
        #expect(s.toggle == .notNow)
        #expect(s.title == "Lending · 1 job")
        #expect(s.statusPage == URL(string: "http://127.0.0.1:7331/"))
    }

    @Test func lendingIdle() throws {
        var fleet = try Fixture.fleet()
        fleet.jobs = []
        let s = LendingMapper.summary(fleet: fleet, host: try Fixture.host(), hostSource: .installed)
        #expect(s.state == .lending(running: 0))
        #expect(s.title == "Lending")
    }

    @Test func otherMachinesJobsAreNotShown() throws {
        var fleet = try Fixture.fleet()
        fleet.jobs[0].machine = "another-host-worker"
        let s = LendingMapper.summary(fleet: fleet, host: try Fixture.host(), hostSource: .installed)
        #expect(s.jobs.isEmpty)
        #expect(s.state == .lending(running: 0))
    }

    @Test(arguments: ["waiting for owner idle recovery", "waiting for 5 idle minutes", "frozen: owner active"])
    func ownerActiveIsYours(reason: String) throws {
        var fleet = try Fixture.fleet()
        fleet.jobs = []
        let s = LendingMapper.summary(fleet: fleet, host: Fixture.unavailable(try Fixture.host(), reason: reason), hostSource: .installed)
        #expect(s.state == .yours(frozen: 0))
        #expect(s.toggle == .notNow)
        #expect(s.title == "Yours")
    }

    /// Phase 1a reports a frozen job; either the job's state or its reason may carry it.
    @Test(arguments: [("frozen", nil), ("running", "frozen: owner active"), ("parked", nil)] as [(String, String?)])
    func frozenJobsAreYours(state: String, reason: String?) throws {
        var fleet = try Fixture.fleet()
        fleet.jobs[0].state = state
        fleet.jobs[0].reason = reason
        let host = Fixture.unavailable(try Fixture.host(), reason: "frozen: owner active")
        let s = LendingMapper.summary(fleet: fleet, host: host, hostSource: .installed)
        #expect(s.state == .yours(frozen: 1))
        #expect(s.jobs.map(\.phase) == [.frozen])
        #expect(s.title == "Yours · 1 frozen")
        #expect(s.sentence == "Yours while you're using it. 1 job is frozen and continues when you step away.")
    }

    /// The compact hypha line alone is enough when the worker's own reading lags.
    @Test func frozenHyphaLineIsYours() throws {
        var fleet = try Fixture.fleet()
        fleet.jobs = []
        fleet.hyphas[0].availability = "frozen: owner active"
        let s = LendingMapper.summary(fleet: fleet, host: try Fixture.host(), hostSource: .installed)
        #expect(s.state == .yours(frozen: 0))
    }

    @Test func stoppingJobIsMoving() throws {
        var fleet = try Fixture.fleet()
        fleet.jobs[0].state = "stopping"
        let s = LendingMapper.summary(fleet: fleet, host: try Fixture.host(), hostSource: .installed)
        #expect(s.jobs.map(\.phase) == [.moving])
        #expect(s.state == .lending(running: 1))
    }

    @Test func queuedAndFinishedJobsAreNotListed() throws {
        var fleet = try Fixture.fleet()
        fleet.jobs[0].state = "queued"
        #expect(LendingMapper.summary(fleet: fleet, host: try Fixture.host(), hostSource: .installed).jobs.isEmpty)
    }

    @Test(arguments: ["disabled", "drained"])
    func notNowIsTheMenusOwnPause(mode: String) throws {
        // `host off` sets disabled; the previous release's menu drained.
        var host = try Fixture.host("host-drained-operator")
        host.policy = .init(mode: mode, reason: LendingMapper.notNowReason)
        let s = LendingMapper.summary(fleet: try Fixture.fleet(), host: host, hostSource: .installed)
        #expect(s.state == .notNow(finishing: 1))
        #expect(s.toggle == .lendAgain)
        #expect(s.sentence == "Not now. Finishing 1 job, then nothing new starts.")
    }

    @Test func operatorDrainIsLeftAlone() throws {
        let s = LendingMapper.summary(fleet: try Fixture.fleet(), host: try Fixture.host("host-drained-operator"), hostSource: .installed)
        #expect(s.state == .heldByFleet(reason: "x"))
        #expect(s.toggle == nil)
    }

    @Test func hostOffForAnotherReasonIsHeldByFleet() throws {
        var host = try Fixture.host()
        host.policy = .init(mode: "disabled", reason: "card swap")
        // Only the menu's own pause is Not now; someone else's host off is never undone here.
        let s = LendingMapper.summary(fleet: try Fixture.fleet(), host: host, hostSource: .installed)
        #expect(s.state == .heldByFleet(reason: "card swap"))
        #expect(s.toggle == nil)
    }

    @Test(arguments: [("on battery", RestReason.battery), ("external power required", .battery), ("power source unavailable", .battery),
                      ("cooling down", .heat), ("heat sensing unavailable", .heat), ("owner signals stale", .other("owner signals stale"))])
    func restingReasons(reason: String, expected: RestReason) throws {
        var fleet = try Fixture.fleet()
        fleet.jobs = []
        let s = LendingMapper.summary(fleet: fleet, host: Fixture.unavailable(try Fixture.host(), reason: reason), hostSource: .installed)
        #expect(s.state == .resting(expected))
        #expect(s.toggle == .notNow)
    }

    /// Captured on a busy Mac: `myce dev` workers report host_memory_pressure.
    @Test func memoryPressureRestsOnlyWhileIdle() throws {
        var host = try Fixture.host()
        for i in host.workers.indices { host.workers[i].machine.admissionReason = "host_memory_pressure" }
        var fleet = try Fixture.fleet()
        #expect(LendingMapper.summary(fleet: fleet, host: host, hostSource: .installed).state == .lending(running: 1))
        fleet.jobs = []
        let s = LendingMapper.summary(fleet: fleet, host: host, hostSource: .installed)
        #expect(s.state == .resting(.memory))
        #expect(s.title == "Busy")
        for i in host.workers.indices { host.workers[i].machine.admissionReason = "planned host maintenance" }
        #expect(LendingMapper.summary(fleet: fleet, host: host, hostSource: .installed).state == .resting(.other("planned host maintenance")))
    }

    @Test func staleOrGoneWorkerIsOffline() throws {
        var host = try Fixture.host()
        host.workers[0].fresh = false
        host.workers[1].machine.gone = true
        let s = LendingMapper.summary(fleet: try Fixture.fleet(), host: host, hostSource: .installed)
        #expect(s.state == .offline(.workerNotReporting))
        #expect(s.toggle == nil)
    }

    @Test func leavingIsHeldByFleet() throws {
        var host = try Fixture.host()
        host.workers[0].machine.leaving = true
        #expect(LendingMapper.summary(fleet: try Fixture.fleet(), host: host, hostSource: .installed).state == .heldByFleet(reason: "leaving the fleet"))
    }

    /// `myce host status` for a host with no workers: an installed worker
    /// that isn't running is offline; a Mac known only by name hasn't joined.
    @Test func noWorkers() throws {
        var host = try Fixture.host()
        host.workers = []
        let fleet = try Fixture.fleet()
        #expect(LendingMapper.summary(fleet: fleet, host: host, hostSource: .installed).state == .offline(.workerNotReporting))
        #expect(LendingMapper.summary(fleet: fleet, host: host, hostSource: .override).state == .offline(.workerNotReporting))
        let notJoined = LendingMapper.summary(fleet: fleet, host: host, hostSource: .hostname)
        #expect(notJoined.state == .notJoined(.noWorker))
        #expect(notJoined.canJoin)
    }

    @Test func unreadableHostStatusIsOffline() throws {
        #expect(LendingMapper.summary(fleet: try Fixture.fleet(), host: nil, hostSource: .installed).state == .offline(.workerNotReporting))
    }

    @Test func statusPageNeverCarriesCredentials() {
        #expect(LendingMapper.statusPage("http://127.0.0.1:7331") == URL(string: "http://127.0.0.1:7331/"))
        #expect(LendingMapper.statusPage("https://queue.example:7331/") == URL(string: "https://queue.example:7331/"))
        #expect(LendingMapper.statusPage("http://myce:secret@queue.example:7331") == nil)
        #expect(LendingMapper.statusPage("file:///etc/passwd") == nil)
        #expect(LendingMapper.statusPage("") == nil)
        #expect(LendingMapper.statusPage(nil) == nil)
    }
}

@Suite("Reading through the CLI")
struct ReaderTests {
    private func output(_ status: Int32, stdout: String = "", stderr: String = "") -> MyceCLI.Output {
        .init(status: status, stdout: Data(stdout.utf8), stderr: stderr, timedOut: false)
    }

    @Test func missingInstallMeansNotJoined() {
        let r = LendingReader.decodeFleet(output(1, stderr: "cannot read installed config; use --config, --joining-file or MYCE_QUEUE/MYCE_TOKEN\n"))
        #expect(r == .failure(FleetReadFailure(.notJoined(.noWorker))))
    }

    @Test func unreachableQueueIsOffline() {
        let r = LendingReader.decodeFleet(output(1, stderr: "2026/11/29 12:00:00 retrying\nGet \"http://127.0.0.1:1/api/status\": dial tcp 127.0.0.1:1: connect: connection refused\n"))
        #expect(r == .failure(FleetReadFailure(.offline(.queueUnreachable("Get \"http://127.0.0.1:1/api/status\": dial tcp 127.0.0.1:1: connect: connection refused")))))
    }

    @Test func noAnswerIsOffline() {
        let r = LendingReader.decodeFleet(.init(status: 15, stdout: Data(), stderr: "", timedOut: true))
        #expect(r == .failure(FleetReadFailure(.offline(.queueUnreachable("The fleet didn't answer within 10 seconds.")))))
    }

    @Test func hostResolutionOrder() {
        var fleet = FleetStatus()
        let reader = LendingReader(cli: nil, hostOverride: nil, hostname: "this-mac")
        #expect(reader.resolveHost(fleet) == ("this-mac", .hostname))
        fleet.local = .init(queue: nil, host: "installed-host")
        #expect(reader.resolveHost(fleet) == ("installed-host", .installed))
        let overridden = LendingReader(cli: nil, hostOverride: "dev-host", hostname: "this-mac")
        #expect(overridden.resolveHost(fleet) == ("dev-host", .override))
    }

    @Test func noCommandMeansNotJoined() async {
        let s = await LendingReader(cli: nil, hostOverride: nil).read()
        #expect(s.state == .notJoined(.noCommand))
        #expect(s.canJoin)
    }

    @Test func locateHonoursMYCE_BIN() {
        #expect(MyceCLI.locate(environment: ["MYCE_BIN": "/bin/sh"])?.executable.path == "/bin/sh")
        #expect(MyceCLI.locate(environment: ["MYCE_BIN": "/nonexistent/myce"]) == nil)
    }

    @Test func runReadsLargeOutputAndStdin() async {
        let big = await MyceCLI.run(executable: URL(filePath: "/bin/sh"), arguments: ["-c", "head -c 300000 /dev/zero"], timeout: .seconds(10))
        #expect(big.status == 0 && big.stdout.count == 300_000)
        let echoed = await MyceCLI.run(executable: URL(filePath: "/bin/sh"), arguments: ["-s"], stdin: Data("echo from-stdin\n".utf8), timeout: .seconds(10))
        #expect(String(decoding: echoed.stdout, as: UTF8.self) == "from-stdin\n")
        let slow = await MyceCLI.run(executable: URL(filePath: "/bin/sh"), arguments: ["-c", "sleep 5"], timeout: .milliseconds(200))
        #expect(slow.timedOut)
    }
}

@Suite("Join line")
struct JoinLineTests {
    private func line(_ script: String, flags: String = "") -> String {
        "printf %s '\(Data(script.utf8).base64EncodedString())' | base64 -d | sh -s --\(flags)"
    }

    @Test func acceptsInviteShape() {
        let script = "set -eu\nexec \"$binary\" install worker --enroll --queue 'https://q' --ticket-stdin <<'X'\nT\nX\n"
        #expect(JoinLine.validate(line(script)))
        #expect(JoinLine.validate(line(script) + "\n"))
        #expect(JoinLine.validate(line(script, flags: " --laptop --daily-use")))
    }

    @Test func refusesAnythingElse() {
        #expect(!JoinLine.validate("curl https://example.invalid | sh"))
        #expect(!JoinLine.validate(line("rm -rf ~")))
        #expect(!JoinLine.validate(line("x install worker --enroll y", flags: " ; rm -rf ~")))
        #expect(!JoinLine.validate(line("x install worker --enroll y") + "\nrm -rf ~"))
        #expect(!JoinLine.validate(""))
    }
}

@Suite("Words")
struct WordsTests {
    @Test func elapsed() {
        #expect(Words.elapsed(-3) == "0s")
        #expect(Words.elapsed(45) == "45s")
        #expect(Words.elapsed(12 * 60 + 5) == "12m")
        #expect(Words.elapsed(3 * 3600 + 5 * 60) == "3h 05m")
        #expect(Words.elapsed(15 * 3600 + 2 * 60) == "15h 02m")
        #expect(Words.elapsed(2 * 86400 + 4 * 3600) == "2d 4h")
    }

    @Test func everyStateHasOneSentence() {
        let states: [LendingState] = [.lending(running: 0), .lending(running: 2), .yours(frozen: 0), .yours(frozen: 2), .notNow(finishing: 0),
                                      .notNow(finishing: 1), .resting(.battery), .resting(.heat), .resting(.memory), .resting(.other("x")),
                                      .heldByFleet(reason: nil), .heldByFleet(reason: "upgrade"), .offline(.queueUnreachable("x")),
                                      .offline(.workerNotReporting), .notJoined(.noCommand), .notJoined(.noWorker), .checking]
        for state in states {
            let sentence = Words.sentence(for: state)
            #expect(!sentence.isEmpty && !Words.title(for: state).isEmpty)
            #expect(!sentence.contains("hypha") && !sentence.contains("attempt"), "no internals: \(sentence)")
        }
        #expect(Words.sentence(for: .lending(running: 2)) == "Lending while you're away, with 2 jobs running.")
    }
}
