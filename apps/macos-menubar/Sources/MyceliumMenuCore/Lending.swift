import Foundation

/// The owner's control. On a laptop it has three choices; elsewhere two.
public enum LendMode: String, CaseIterable, Sendable {
    case off
    /// Lend only while the lid is closed and the Mac is on power.
    ///
    /// TODO(#2682): Lid closed is not available yet. Without an external
    /// display a Mac sleeps when its lid closes, and no supported API keeps it
    /// awake: the macOS SDK documents kIOPMAssertionTypePreventSystemSleep as
    /// deprecated and "not supported in any OS X releases", and the supported
    /// kIOPMAssertPreventUserIdleSystemSleep still allows sleep on lid close.
    /// Enable this choice (`LendMode.available`) once a supported way exists;
    /// until then the control shows it disabled.
    case lidClosed
    case on

    public static func choices(laptop: Bool) -> [LendMode] { laptop ? [.off, .lidClosed, .on] : [.off, .on] }

    public var available: Bool { self != .lidClosed }

    public var title: String {
        switch self {
        case .off: "Off"
        case .lidClosed: "Lid closed"
        case .on: "On"
        }
    }
}

/// Whether the fleet can use a Mac that is On, as the fleet last said.
public enum FleetLink: Equatable, Sendable {
    /// The worker runs and the fleet hasn't taken it up yet.
    case connecting
    case ready
    /// Someone set this Mac aside in the fleet, so no work comes.
    case paused
    case unreachable
}

/// What this Mac is doing for the fleet, from launchd's view of the worker and
/// the switch action in flight, if any.
public enum Phase: Equatable, Sendable {
    /// No worker is installed on this Mac.
    case notSetUp
    case off
    /// On was chosen; the worker hasn't started yet.
    case starting
    case lending
    /// Off was chosen; the worker is moving its work away before it exits.
    case stopping

    /// The worker process is the only truth: it runs, or it doesn't. A pending
    /// action only says which way it's heading. After a restart nothing is
    /// pending and a personal worker isn't running, so the Mac starts Off.
    public static func of(_ reading: ServiceReading, pending: LendMode?) -> Phase {
        guard reading.installed else { return .notSetUp }
        switch (reading.worker != nil, pending) {
        case (true, .off): return .stopping
        case (true, _): return .lending
        case (false, .on): return .starting
        case (false, _): return .off
        }
    }

    /// The choice the control shows.
    public var mode: LendMode {
        switch self {
        case .starting, .lending: .on
        case .notSetUp, .off, .stopping: .off
        }
    }

    /// Whether a pending action has arrived, so the model can drop it.
    public func settles(_ pending: LendMode) -> Bool {
        switch pending {
        case .on: self == .lending || self == .notSetUp
        case .off: self == .off || self == .notSetUp
        case .lidClosed: true
        }
    }
}
