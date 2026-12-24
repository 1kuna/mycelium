import Foundation

/// All owner-facing wording in one place: plain, short, no internals.
public enum Words {
    /// The big word the popover leads with when there's no number to show.
    public static func headline(_ phase: Phase) -> String {
        switch phase {
        case .notSetUp: "Not set up"
        case .off: "Off"
        case .starting: "Starting"
        case .lending: "On"
        case .stopping: "Stopping"
        }
    }

    /// The big word while On without a figure to show; nil when the figure leads.
    public static func headline(_ link: FleetLink, jobs: Int) -> String? {
        switch link {
        case .unreachable: "No answer"
        case .paused: "Paused"
        case .connecting: jobs > 0 ? nil : "Connecting"
        case .ready: jobs > 0 ? nil : "Ready"
        }
    }

    public static func sentence(_ link: FleetLink, jobs: Int) -> String {
        switch link {
        case .unreachable: "This Mac can't reach its fleet. It keeps trying, and jobs already here carry on."
        case .paused: "Your fleet has set this Mac aside, so no new work comes."
        case .connecting where jobs == 0: "Checking in with the fleet."
        case .ready where jobs == 0: "On, and waiting for work."
        case .connecting, .ready: jobs == 1 ? "of this Mac is working on 1 job" : "of this Mac is working on \(jobs) jobs"
        }
    }

    public static func quit(_ phase: Phase) -> String { phase == .lending ? "Switch off and quit" : "Quit" }

    /// The menu-bar item, read aloud and shown on hover.
    public static func menuBar(_ phase: Phase, link: FleetLink, jobs: Int, share: Double, updateReady: Bool) -> String {
        var text = "Mycelium: " + headline(phase)
        if phase == .lending {
            text += ", " + (headline(link, jobs: jobs)?.lowercased() ?? "\(jobs == 1 ? "1 job" : "\(jobs) jobs"), \(lent(share))% of this Mac")
        }
        return updateReady ? text + ". Update ready" : text
    }

    public static func sentence(_ phase: Phase) -> String {
        switch phase {
        case .notSetUp: "Mycelium's worker isn't installed on this Mac."
        case .off: "Nothing from the fleet runs on this Mac."
        case .starting: "Starting Mycelium on this Mac."
        case .lending: "On, and waiting for work."
        case .stopping: "Saving this Mac's jobs so other machines can carry on."
        }
    }

    /// Where to get the join code. The word joiners keep --app on one line.
    public static func nearby(_ fleet: Bool?) -> String {
        switch fleet {
        case true?: "Your fleet is on this network. Run myce invite -\u{2060}-\u{2060}app on one of its machines and type the code here."
        case false?: "No fleet found on this network. Connect to its network, or get a code that includes its address: myce invite -\u{2060}-\u{2060}app --queue HOST."
        case nil: "Run myce invite -\u{2060}-\u{2060}app on a fleet machine and type the code here. Allow Local Network access if macOS asks."
        }
    }

    public static func updateTitle(_ update: AppUpdate) -> String {
        switch update {
        case .ready: "Update ready"
        case .installing: "Updating…"
        case .behind: "Your fleet has a newer version"
        case .failed: "The update didn't install"
        }
    }

    /// The first changes of an update, or what happens next.
    public static func updateLines(_ update: AppUpdate, working: Bool = false) -> [String] {
        switch update {
        case .ready(let notes): Array(notes.prefix(2)) + [working ? "Takes a moment. Your jobs keep running." : "Takes a moment, then Mycelium reopens."]
        case .installing: ["Mycelium reopens in a moment."]
        case .behind: ["It downloads by itself as soon as it's available. This Mac can keep lending meanwhile."]
        case .failed(let reason): [reason, "This version still works. Mycelium tries again within the hour."]
        }
    }

    /// Whole percent, without the sign: 0.384 → "38".
    public static func percent(_ fraction: Double) -> String {
        "\(Int((max(0, min(1, fraction)) * 100).rounded()))"
    }

    /// The share lent while jobs run, which is never nothing: 0.002 → "<1".
    public static func lent(_ share: Double) -> String { share < 0.005 ? "<1" : percent(share) }

    /// Gigabytes, whole when ten or more: 21.3 GB → "21", 3.46 → "3.5".
    public static func gigabytes(_ bytes: UInt64) -> String {
        let gb = Double(bytes) / 1_073_741_824
        if gb < 0.05 { return "0" }
        return gb >= 10 || gb == gb.rounded() ? "\(Int(gb.rounded()))" : String(format: "%.1f", gb)
    }

    /// Busy cores, whole when one or more: 6.7 → "7", 0.4 → "0.4".
    public static func cores(_ cores: Double) -> String {
        cores >= 1 || cores < 0.05 ? "\(Int(cores.rounded()))" : String(format: "%.1f", cores)
    }

    /// Compact elapsed time: 45 s, 18 min, 3 h 05 min, 2 d 4 h.
    public static func elapsed(_ seconds: TimeInterval) -> String {
        let s = max(0, Int(seconds))
        switch s {
        case ..<60: return "\(s) s"
        case ..<3600: return "\(s / 60) min"
        case ..<86400: return String(format: "%d h %02d min", s / 3600, s % 3600 / 60)
        default: return "\(s / 86400) d \(s % 86400 / 3600) h"
        }
    }
}
