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
    public private(set) var statusPage: URL?
    public private(set) var error: String?
    public private(set) var settingsBusy = false
    public var location: String { service.location }
    private var pending: LendMode?
    private let service = WorkerService()
    private var counters: CounterSnapshot?
    private var loop: Task<Void, Never>?
    private var refreshing = false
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
        PopoverState(phase: phase, laptop: laptop, busy: pending != nil || settingsBusy, usage: usage, history: history,
                     jobs: jobs, now: .now, statusPage: statusPage, error: error)
    }

    public func choose(_ mode: LendMode) {
        guard !settingsBusy, pending == nil, mode.available, mode != phase.mode, phase != .notSetUp else { return }
        pending = mode
        error = nil
        let service = self.service
        Task {
            if let failure = mode == .on ? await service.start() : await service.leave() {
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

    public func join(code: String, data: String) async {
        guard phase == .notSetUp, !settingsBusy else { return }
        settingsBusy = true
        error = await service.join(code: code, data: data)
        settingsBusy = false
        await refresh()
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
        await sample()
        if phase == .lending || phase == .stopping || menuOpen {
            if let status = await service.status() {
                jobs = phase == .off ? [] : status.localJobs()
                statusPage = status.statusPage
            } else {
                jobs = []
                statusPage = nil
            }
        } else {
            jobs = []
        }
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
