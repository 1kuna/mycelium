import Foundation
import Testing
@testable import MyceliumMenuCore

@Suite("The switch follows the worker")
struct PhaseTests {
    let off = ServiceReading(installed: true, worker: nil, roots: [])
    let running = ServiceReading(installed: true, worker: 42, roots: [42])

    @Test func afterRestartTheMacIsOff() {
        // Nothing pending and a personal worker that didn't start at login.
        #expect(Phase.of(off, pending: nil) == .off)
        #expect(Phase.of(off, pending: nil).mode == .off)
    }

    @Test func aRunningWorkerIsLending() {
        #expect(Phase.of(running, pending: nil) == .lending)
        #expect(Phase.of(running, pending: .on) == .lending)
        #expect(Phase.lending.settles(.on))
    }

    @Test func choicesInFlight() {
        #expect(Phase.of(off, pending: .on) == .starting)
        #expect(Phase.starting.mode == .on)
        #expect(!Phase.starting.settles(.on))
        #expect(Phase.of(running, pending: .off) == .stopping)
        #expect(Phase.stopping.mode == .off)
        #expect(!Phase.stopping.settles(.off))
        #expect(Phase.off.settles(.off))
    }

    @Test func noWorkerInstalled() {
        let none = ServiceReading(installed: false, worker: nil, roots: [])
        #expect(Phase.of(none, pending: nil) == .notSetUp)
        #expect(Phase.of(none, pending: .on) == .notSetUp)
    }

    @Test func lidClosedWaitsForASupportedWayToStayAwake() {
        #expect(LendMode.choices(laptop: true) == [.off, .lidClosed, .on])
        #expect(LendMode.choices(laptop: false) == [.off, .on])
        #expect(!LendMode.lidClosed.available)
    }
}

@Suite("launchctl list")
struct ServiceReadingTests {
    @Test func findsTheWorkerAndItsCustodians() {
        let text = """
        PID\tStatus\tLabel
        501\t0\tcom.apple.something
        -\t0\tlocal.mycelium.preflight.x
        812\t0\tlocal.mycelium.worker
        913\t0\tlocal.mycelium.attempt.abc
        -\t0\tlocal.mycelium.attempt.old
        """
        let reading = ServiceReading.parse(text)
        #expect(reading == ServiceReading(installed: true, worker: 812, roots: [812, 913]))
    }

    @Test func aLoadedWorkerThatIsntRunning() {
        let reading = ServiceReading.parse("PID\tStatus\tLabel\n-\t0\tlocal.mycelium.worker\n")
        #expect(reading == ServiceReading(installed: true, worker: nil, roots: []))
    }

    @Test func noWorker() {
        #expect(!ServiceReading.parse("PID\tStatus\tLabel\n1\t0\tcom.apple.x\n").installed)
    }
}

@Suite("myce status --json")
struct StatusTests {
    static func fixture() throws -> Data {
        let url = try #require(Bundle.module.url(forResource: "status-one-running", withExtension: "json", subdirectory: "Fixtures"))
        return try Data(contentsOf: url)
    }

    @Test func jobsOnThisMacOnly() throws {
        var status = try MyceJSON.decoder().decode(FleetStatus.self, from: Self.fixture())
        #expect(status.localJobs().isEmpty) // No installed worker named.
        status.local?.host = "fake-1"
        let job = try #require(status.localJobs().first)
        #expect(job.name == "demo-train")
        #expect(job.project == "default")
        #expect(abs(try #require(job.since).timeIntervalSince(try #require(MyceJSON.parseDate("2026-11-29T17:25:47.307581Z")))) < 0.000_01)
        status.local?.host = "fake-2"
        #expect(status.localJobs().isEmpty)
        #expect(status.statusPage == URL(string: "http://127.0.0.1:7331/"))
    }

    @Test func onlyRunningWorkCounts() {
        let status = FleetStatus(jobs: [
            .init(id: "b", state: "running", machine: "mac", since: Date(timeIntervalSince1970: 20)),
            .init(id: "a", state: "stopping", machine: "mac", since: Date(timeIntervalSince1970: 10)),
            .init(id: "c", state: "queued", machine: "mac"),
            .init(id: "d", state: "running", machine: "other"),
        ], local: .init(queue: "http://user:pw@q:1", host: "mac"))
        #expect(status.localJobs().map(\.id) == ["a", "b"])
        #expect(status.statusPage == nil) // Never show credentials.
    }
}

@Suite("On says whether the fleet can use this Mac")
struct FleetLinkTests {
    func link(_ state: String?, _ detail: String? = nil) -> FleetLink {
        FleetStatus(machines: [.init(id: "mac", state: state, detail: detail), .init(id: "other", state: "idle")],
                    local: .init(host: "mac")).link
    }

    @Test func followsTheFleetsView() {
        #expect(link("idle") == .ready && link("busy") == .ready)
        #expect(link("off", "off: leaving") == .connecting) // Until the first check-in after On.
        #expect(link("off", "off: maintenance") == .paused)
        #expect(link("silent") == .connecting && link(nil) == .connecting)
        #expect(FleetStatus(local: .init(host: "mac")).link == .connecting)
    }

    @Test func wordsMatchWhatHappens() {
        #expect(Words.lent(0.002) == "<1" && Words.lent(0.38) == "38")
        #expect(Words.quit(.lending) != Words.quit(.off))
    }
}

@Suite("Usage from OS counters")
struct UsageTests {
    let gb: UInt64 = 1 << 30

    @Test func sharesPerProcess() {
        let earlier = CounterSnapshot(at: 100, processes: [
            1: .init(cpuNanoseconds: 1_000_000_000, gpuNanoseconds: 0, memoryBytes: gb),
            2: .init(cpuNanoseconds: 9_000_000_000, gpuNanoseconds: 0, memoryBytes: gb), // ends
        ])
        let later = CounterSnapshot(at: 110, processes: [
            1: .init(cpuNanoseconds: 41_000_000_000, gpuNanoseconds: 5_000_000_000, memoryBytes: 2 * gb),
            3: .init(cpuNanoseconds: 20_000_000_000, gpuNanoseconds: 0, memoryBytes: 6 * gb), // started
        ])
        let usage = Usage.between(earlier, later, totalCores: 16, totalMemoryBytes: 64 * gb)
        #expect(usage.cpuCores == 6) // (40 + 20) s of CPU over 10 s
        #expect(usage.gpu == 0.5)
        #expect(usage.memoryBytes == 8 * gb)
        #expect(usage.share == 0.5) // GPU is the busiest resource.
    }

    @Test func countersNeverRunBackwards() {
        let earlier = CounterSnapshot(at: 0, processes: [7: .init(cpuNanoseconds: 50, gpuNanoseconds: 50, memoryBytes: 0)])
        let later = CounterSnapshot(at: 1, processes: [7: .init(cpuNanoseconds: 10, gpuNanoseconds: 10, memoryBytes: 0)])
        #expect(Usage.between(earlier, later, totalCores: 4, totalMemoryBytes: gb).share == 0)
    }

    @Test func historyKeepsOneHour() {
        var history = ShareHistory()
        let start = Date(timeIntervalSince1970: 0)
        for step in 0...1440 {
            history.append(0.5, at: start.addingTimeInterval(Double(step) * 5))
        }
        #expect(history.points.count == 721)
        #expect(history.points.first?.at == start.addingTimeInterval(3600))
    }

    @Test func gpuClientsNameTheirProcess() {
        #expect(UsageReader.creatorPID("pid 1234, python3") == 1234)
        #expect(UsageReader.creatorPID("WindowServer") == nil)
    }

    @Test func treeIncludesChildren() throws {
        let child = Process()
        child.executableURL = URL(filePath: "/bin/sleep")
        child.arguments = ["30"]
        try child.run()
        defer { child.terminate() }
        let me = getpid()
        let tree = UsageReader.descendants(of: [me])
        #expect(tree.contains(me))
        #expect(tree.contains(child.processIdentifier))
        let snapshot = UsageReader.snapshot(roots: [me])
        #expect(try #require(snapshot.processes[me]).cpuNanoseconds > 0)
        #expect(try #require(snapshot.processes[me]).memoryBytes > 0)
    }
}

@Suite("Wording")
struct WordsTests {
    @Test func figures() {
        #expect(Words.percent(0.384) == "38")
        #expect(Words.gigabytes(21 << 30) == "21")
        #expect(Words.gigabytes(UInt64(3.5 * 1_073_741_824)) == "3.5")
        #expect(Words.cores(6.7) == "7")
        #expect(Words.cores(0.4) == "0.4")
        #expect(Words.elapsed(18 * 60 + 5) == "18 min")
        #expect(Words.elapsed(3 * 3600 + 5 * 60) == "3 h 05 min")
    }
}

@Suite("Join progress")
struct JoinProgressTests {
    let t0 = Date(timeIntervalSince1970: 1_000_000)

    @Test func stepsFollowMyceLines() throws {
        var p = JoinProgress.mac
        for line in [
            #"{"step":"find","state":"running","detail":"Looking for a Mycelium fleet on this network"}"#,
            #"{"step":"find","state":"done","detail":"https://queue.example:7332"}"#,
            #"{"step":"verify","state":"running"}"#,
            "not a step",
        ] {
            if let e = StepEvent.parse(line) { p.apply(e, at: t0) }
        }
        p.apply(try #require(StepEvent.parse(#"{"step":"verify","state":"done"}"#)), at: t0.addingTimeInterval(2))
        p.apply(StepEvent(step: "install", state: "running", detail: "Installing", done: 25, total: 100), at: t0.addingTimeInterval(2))
        #expect(p.steps.map(\.state) == [.done, .done, .running, .waiting])
        #expect(p.steps[0].detail == "https://queue.example:7332")
        #expect(p.steps[1].elapsed(at: t0.addingTimeInterval(9)) == 2)
        #expect(p.steps[2].fraction == 0.25)
        #expect(p.claimed && !p.failed)
    }

    @Test func anUnattributedErrorFailsTheRunningStep() {
        var p = JoinProgress.mac
        p.apply(StepEvent(step: "find", state: "running"), at: t0)
        p.fail("no Mycelium fleet answered on this network", at: t0)
        #expect(p.steps[0].state == .failed)
        #expect(p.steps[0].detail.contains("no Mycelium fleet"))
        #expect(p.failed && !p.claimed)
        // A step the CLI already failed keeps its own message.
        p.fail("exit 1", at: t0)
        #expect(p.steps[0].detail.contains("no Mycelium fleet"))
    }
}

@Suite("App release")
struct AppReleaseTests {
    @Test func matchesTheFleetByItsTime() throws {
        let app = try #require(AppRelease("v7.0.20261222231500-g55abb5ac2"))
        let fleet = try #require(AppRelease("v7.0.20261223020209-g600232374"))
        #expect(app.isOlder(than: fleet) && !fleet.isOlder(than: app) && !app.isOlder(than: app))
        #expect(fleet.feed.hasSuffix("/download/v7.0.20261223020209-g600232374/appcast-macos.xml"))
        #expect(AppRelease("dev") == nil && AppRelease("v7.0.1/../x-g600232374") == nil && AppRelease(nil) == nil)
    }
}
