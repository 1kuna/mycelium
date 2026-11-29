import Foundation

/// All owner-facing wording in one place: plain, short, no internals.
public enum Words {
    public static func title(for state: LendingState) -> String {
        switch state {
        case .lending(let n): n == 0 ? "Lending" : "Lending · \(jobs(n))"
        case .yours(let n): n == 0 ? "Yours" : "Yours · \(n) frozen"
        case .notNow: "Not now"
        case .resting(.battery): "On battery"
        case .resting(.heat): "Cooling down"
        case .resting(.memory): "Busy"
        case .resting: "Waiting"
        case .heldByFleet: "Paused"
        case .offline: "Offline"
        case .notJoined: "Not joined"
        case .checking: "Checking"
        }
    }

    public static func sentence(for state: LendingState) -> String {
        switch state {
        case .lending(0):
            "Lending while you're away, ready for the next job."
        case .lending(let n):
            "Lending while you're away, with \(jobs(n)) running."
        case .yours(0):
            "Yours while you're using it. Nothing new starts until you step away."
        case .yours(let n):
            "Yours while you're using it. \(n == 1 ? "1 job is" : "\(n) jobs are") frozen and \(n == 1 ? "continues" : "continue") when you step away."
        case .notNow(0):
            "Not now. This Mac won't take work until you lend it again."
        case .notNow(let n):
            "Not now. Finishing \(jobs(n)), then nothing new starts."
        case .resting(.battery):
            "On battery. Lending resumes when you plug in."
        case .resting(.heat):
            "Cooling down. Lending resumes when this Mac is cool."
        case .resting(.memory):
            "Busy. Lending resumes when this Mac has memory to spare."
        case .resting(.other(let reason)):
            "Not lending right now: \(reason)."
        case .heldByFleet(let reason?):
            "Paused from the fleet: \(reason)."
        case .heldByFleet(nil):
            "Paused from the fleet. It lends again when the fleet resumes it."
        case .offline(.queueUnreachable):
            "Can't reach your fleet right now."
        case .offline(.workerNotReporting):
            "This Mac's worker isn't running."
        case .notJoined(.noCommand), .notJoined(.noWorker):
            "This Mac isn't part of your fleet yet."
        case .checking:
            "Checking this Mac…"
        }
    }

    public static func jobs(_ n: Int) -> String { n == 1 ? "1 job" : "\(n) jobs" }

    public static func phase(_ phase: JobPhase) -> String {
        switch phase {
        case .running: "Running"
        case .frozen: "Frozen"
        case .moving: "Moving"
        }
    }

    /// Compact elapsed time: 45s, 12m, 3h 05m, 2d 4h.
    public static func elapsed(_ seconds: TimeInterval) -> String {
        let s = max(0, Int(seconds))
        switch s {
        case ..<60: return "\(s)s"
        case ..<3600: return "\(s / 60)m"
        case ..<86400: return String(format: "%dh %02dm", s / 3600, s % 3600 / 60)
        default: return "\(s / 86400)d \(s % 86400 / 3600)h"
        }
    }
}
