import Foundation

/// What this Mac is doing for the fleet, as its owner thinks about it.
public enum LendingState: Equatable, Sendable {
    /// Lending while the owner is away; `running` jobs are on this Mac.
    case lending(running: Int)
    /// The owner is using this Mac. `frozen` jobs wait in place (MY-65 phase 1a).
    case yours(frozen: Int)
    /// The owner chose Not now; `finishing` jobs run to the end, nothing new starts.
    case notNow(finishing: Int)
    /// The Mac itself is holding back: on battery, too warm, or unsure.
    case resting(RestReason)
    /// Someone else paused this host from the fleet; the menu doesn't undo that.
    case heldByFleet(reason: String?)
    case offline(OfflineReason)
    case notJoined(NotJoinedReason)
    /// Before the first reading.
    case checking
}

public enum RestReason: Equatable, Sendable {
    case battery
    case heat
    /// This Mac is short on memory, so the fleet stops placing work here.
    case memory
    case other(String)
}

public enum OfflineReason: Equatable, Sendable {
    /// The fleet's queue didn't answer.
    case queueUnreachable(String)
    /// The queue answered but this Mac's worker isn't reporting.
    case workerNotReporting
}

public enum NotJoinedReason: Equatable, Sendable {
    /// No `myce` command on this Mac.
    case noCommand
    /// `myce` exists but no worker for this Mac is known to a fleet.
    case noWorker
}

public enum JobPhase: Equatable, Sendable {
    case running
    /// Paused in place because the owner came back (phase 1a).
    case frozen
    /// Stopping here to save and continue on another machine.
    case moving
}

/// A job on this Mac, without internals.
public struct LentJob: Equatable, Sendable, Identifiable {
    public var id: String
    public var name: String
    public var project: String
    public var phase: JobPhase
    public var since: Date?
}

public enum ToggleAction: Equatable, Sendable {
    case notNow
    case lendAgain
}

/// Where the host name used for `myce host status` came from.
public enum HostSource: Equatable, Sendable {
    /// Set explicitly (MYCE_MENUBAR_HOST or the `host` default).
    case override
    /// The installed worker's host, as `myce status --json` reported it.
    case installed
    /// This Mac's host name, which is what an installed worker uses by default.
    case hostname
}

/// Everything the menu shows, derived purely from CLI output.
public struct LendingSummary: Equatable, Sendable {
    public var state: LendingState
    public var jobs: [LentJob]
    public var statusPage: URL?
    public var host: String?

    public var toggle: ToggleAction? {
        switch state {
        case .lending, .yours, .resting: .notNow
        case .notNow: .lendAgain
        case .heldByFleet, .offline, .notJoined, .checking: nil
        }
    }

    /// One plain sentence about the current state.
    public var sentence: String { Words.sentence(for: state) }

    /// The short label beside the menu-bar icon, also used for accessibility.
    public var title: String { Words.title(for: state) }

    public var canJoin: Bool {
        if case .notJoined = state { return true }
        return false
    }

    public static let checking = LendingSummary(state: .checking, jobs: [], statusPage: nil, host: nil)
}

public enum LendingMapper {
    /// The reason the menu writes with `host off`, so it only ever turns on
    /// its own pause and leaves a host someone else turned off alone.
    public static let notNowReason = "owner chose Not now in the menu bar"

    /// Maps the two CLI readings to what the owner sees. `host` is nil when
    /// `myce host status` could not be read.
    public static func summary(fleet: FleetStatus, host: HostStatus?, hostSource: HostSource) -> LendingSummary {
        var summary = LendingSummary(state: .checking, jobs: [], statusPage: statusPage(fleet.local?.queue), host: host?.host)
        guard let host else {
            summary.state = .offline(.workerNotReporting)
            return summary
        }
        let machines = Set(host.workers.map(\.machine.id))
        guard !machines.isEmpty else {
            // An installed worker that isn't reporting is offline; a Mac with
            // only the command has simply not joined.
            summary.state = hostSource == .hostname ? .notJoined(.noWorker) : .offline(.workerNotReporting)
            return summary
        }
        summary.jobs = fleet.jobs.compactMap { job in
            guard let machine = job.machine, machines.contains(machine), let phase = phase(of: job) else { return nil }
            return LentJob(id: job.id, name: job.name.isEmpty ? job.id : job.name, project: job.project, phase: phase, since: job.since)
        }
        .sorted { ($0.since ?? .distantFuture, $0.id) < ($1.since ?? .distantFuture, $1.id) }

        let active = summary.jobs.filter { $0.phase != .frozen }.count
        let frozen = summary.jobs.count - active
        let live = host.workers.filter { $0.fresh && !$0.machine.gone }
        if live.isEmpty {
            summary.state = .offline(.workerNotReporting)
            return summary
        }
        if host.policy.mode != "enabled" {
            // A Mac paused by the previous release's menu is drained, not off.
            if host.policy.mode == "disabled" || host.policy.mode == "drained", host.policy.reason == notNowReason {
                summary.state = .notNow(finishing: active)
            } else {
                summary.state = .heldByFleet(reason: host.policy.reason?.nonEmpty)
            }
            return summary
        }
        if live.contains(where: \.machine.leaving) {
            summary.state = .heldByFleet(reason: "leaving the fleet")
            return summary
        }
        let hypha = fleet.hyphas.filter { machines.contains($0.id) }.map(\.availability)
        let ownerFrozen = hypha.contains { ownerActive($0) }
        if frozen > 0 || ownerFrozen {
            summary.state = .yours(frozen: frozen)
            return summary
        }
        if let held = live.compactMap(\.machine.availability).first(where: { !$0.available }) {
            let reason = held.reason ?? ""
            summary.state = ownerActive(reason) ? .yours(frozen: frozen) : .resting(restReason(reason))
            return summary
        }
        // A reason the queue holds new work back means resting only while
        // nothing runs; with jobs running it's just a full Mac, still lending.
        if active == 0, let reason = live.compactMap(\.machine.admissionReason?.nonEmpty).first {
            summary.state = .resting(restReason(reason))
            return summary
        }
        summary.state = .lending(running: active)
        return summary
    }

    static func phase(of job: FleetStatus.Job) -> JobPhase? {
        let state = job.state.lowercased()
        let reason = (job.reason ?? "").lowercased()
        if state == "frozen" || state == "parked" || reason.hasPrefix("frozen") || reason.hasPrefix("parked") {
            return .frozen
        }
        switch state {
        case "running": return .running
        case "stopping": return .moving
        default: return nil
        }
    }

    /// Owner-presence wording from the worker, current and planned:
    /// "waiting for owner idle recovery", the older "waiting for 5 idle
    /// minutes", and phase 1a's "frozen: owner active".
    static func ownerActive(_ reason: String) -> Bool {
        let r = reason.lowercased()
        return r.contains("owner idle") || r.contains("idle minutes") || r.contains("owner active")
            || r.contains("in use by its owner") || r.hasPrefix("frozen")
    }

    static func restReason(_ reason: String) -> RestReason {
        let r = reason.lowercased()
        if r.contains("battery") || r.contains("external power") || r.contains("power source") {
            return .battery
        }
        if r.contains("cool") || r.contains("heat") || r.contains("thermal") || r.contains("hot") {
            return .heat
        }
        if r.contains("memory") {
            return .memory
        }
        return .other(reason.replacingOccurrences(of: "_", with: " "))
    }

    static func statusPage(_ queue: String?) -> URL? {
        guard let queue = queue?.nonEmpty, let url = URL(string: queue),
              let scheme = url.scheme?.lowercased(), scheme == "http" || scheme == "https",
              url.host != nil, url.user == nil, url.password == nil
        else { return nil }
        return url.appending(path: "/")
    }
}

extension String {
    var nonEmpty: String? {
        let t = trimmingCharacters(in: .whitespacesAndNewlines)
        return t.isEmpty ? nil : t
    }
}
