import Foundation
import MyceliumMenuCore
import Observation

/// Reads launchd, the OS counters and (while lending, or while the popover is
/// open) `myce status`, and runs the owner's choice. The app starts with
/// nothing pending, so the control shows what's really running: after a
/// restart a personal worker isn't, and the Mac is Off.
@MainActor
@Observable
public final class MenuModel {
    public private(set) var reading = ServiceReading(installed: false, worker: nil, roots: [])
    public private(set) var usage = Usage.zero
    public private(set) var history = ShareHistory()
    public private(set) var jobs: [LocalJob] = []
    public private(set) var link = FleetLink.connecting
    public private(set) var statusPage: URL?
    public private(set) var error: String?
    public private(set) var settingsBusy = false
    /// Steps of the join in progress or the last one that failed.
    public private(set) var joining: JoinProgress?
    /// Whether a fleet answers on this network; nil until known.
    public private(set) var fleetNearby: Bool?
    public var location: String { service.location }
    /// The version this app was built as, and the one its fleet runs.
    public let release = AppRelease(Bundle.main.object(forInfoDictionaryKey: "MyceRelease") as? String)
    public private(set) var fleetRelease: AppRelease?
    /// Set by the updater, which also provides the two actions.
    public var update: AppUpdate?
    public var installUpdate: () -> Void = {}
    public var lookForUpdate: () -> Void = {}
    private var pending: LendMode?
    private var stoppingNow = false
    private let service = WorkerService()
    private var counters: CounterSnapshot?
    private var loop: Task<Void, Never>?
    private var refreshing = false
    private var statusAt = Date.distantPast
    private var asking = false
    private var misses = 0
    private let laptop = UsageReader.isLaptop

    public var menuOpen = false {
        didSet { if menuOpen && !oldValue { Task { await refresh() } } }
    }

    public init() {
        loop = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { return }
                await self.refresh()
                // Five seconds keeps the app's own cost negligible and gives
                // the hour of history 720 points; two while the owner looks.
                try? await Task.sleep(for: self.menuOpen ? .seconds(2) : .seconds(5))
            }
        }
    }

    public var phase: Phase { Phase.of(reading, pending: pending) }

    public var state: PopoverState {
        PopoverState(phase: phase, link: link, laptop: laptop, busy: pending != nil || settingsBusy, stoppingNow: stoppingNow, usage: usage, history: history,
                     jobs: jobs, now: .now, statusPage: statusPage, error: error, update: updateShown, settingUp: settingsBusy)
    }

    public var updateShown: AppUpdate? { update ?? (behind ? .behind : nil) }

    public var updateReady: Bool {
        if case .ready = update { true } else { false }
    }

    private var behind: Bool {
        guard let release, let fleetRelease else { return false }
        return release.isOlder(than: fleetRelease)
    }

    public func choose(_ mode: LendMode) {
        guard !settingsBusy, pending == nil, mode.available, mode != phase.mode, phase != .notSetUp else { return }
        stoppingNow = false
        pending = mode
        error = nil
        let service = self.service
        Task {
            if let failure = mode == .on ? await service.start() : await service.off() {
                pending = nil
                error = mode == .on ? "Couldn't switch on: \(failure)" : "Couldn't switch off: \(failure)"
            } else if mode == .on, await service.read().worker == nil {
                // launchd started it and it has already exited.
                pending = nil
                error = "Mycelium's worker stopped as soon as it started."
            }
            await refresh()
        }
    }

    /// Ends jobs that are still saving after Off.
    public func stopNow() {
        guard phase == .stopping, !stoppingNow else { return }
        stoppingNow = true
        Task {
            if let failure = await service.off() { error = "Couldn't stop: \(failure)" }
        }
    }

    /// Quitting takes the switch away, so it switches Off first.
    public func quit(then exit: @escaping () -> Void) {
        Task {
            while pending == .on { try? await Task.sleep(for: .milliseconds(200)) }
            choose(.off)
            while pending == .off { try? await Task.sleep(for: .milliseconds(200)) }
            if phase == .off || phase == .notSetUp { exit() }
        }
    }

    public func join(code: String, data: String) async {
        guard phase == .notSetUp, !settingsBusy else { return }
        settingsBusy = true
        error = nil
        if joining?.claimed != true { joining = .mac }
        let (events, sink) = AsyncStream.makeStream(of: StepEvent.self)
        let service = self.service
        let run = Task.detached { () -> String? in
            let failure = await service.join(code: code, data: data) { sink.yield($0) }
            sink.finish()
            return failure
        }
        for await event in events { joining?.apply(event) }
        let failure = await run.value
        if let failure {
            joining?.fail(failure)
            error = failure
        } else {
            joining = nil
        }
        settingsBusy = false
        await refresh()
    }

    public func lookForFleet() async {
        guard phase == .notSetUp, fleetNearby == nil else { return }
        fleetNearby = await service.fleetNearby()
    }

    public func move(to data: String) async {
        guard phase == .off, pending == nil, !settingsBusy else { return }
        settingsBusy = true
        error = await service.move(to: data)
        settingsBusy = false
        await refresh()
    }

    func refresh() async {
        guard !refreshing else { return }
        refreshing = true
        defer { refreshing = false }
        let before = phase
        let service = self.service
        reading = await service.read()
        if let pending, phase.settles(pending) {
            self.pending = nil
        }
        if pending == nil, before == .lending, phase == .off {
            error = "Mycelium's worker stopped."
        }
        if before != .lending, phase == .lending { link = .connecting }
        if phase == .off || phase == .notSetUp { jobs = [] }
        await sample()
        // While Off and closed, an occasional read still notices a new fleet version.
        if phase == .lending || phase == .stopping || menuOpen || phase == .off && statusAt.timeIntervalSinceNow < -1800 {
            Task { await askFleet() }
        }
    }

    /// Apart from the readings above, so a slow or missing fleet never delays
    /// what the switch shows.
    private func askFleet() async {
        guard !asking else { return }
        asking = true
        defer { asking = false }
        statusAt = .now
        guard let status = await service.status() else {
            // One miss can be a hiccup. The jobs last seen here still run.
            misses += 1
            if misses > 1 { link = .unreachable }
            return
        }
        misses = 0
        let on = phase == .lending || phase == .stopping
        jobs = on ? status.localJobs() : []
        link = status.link
        statusPage = status.statusPage
        let known = fleetRelease
        fleetRelease = AppRelease(status.queueRelease) ?? known
        if fleetRelease != known && behind { lookForUpdate() }
    }

    private func sample() async {
        let roots = reading.roots
        let next = await Task.detached { UsageReader.snapshot(roots: roots) }.value
        if let counters {
            usage = Usage.between(counters, next, totalCores: UsageReader.totalCores, totalMemoryBytes: UsageReader.totalMemoryBytes)
        }
        counters = next
        history.append(phase == .lending ? usage.share : 0, at: .now)
    }
}
