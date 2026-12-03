import Foundation

/// This Mac's installed worker, as launchd runs it. On starts it; Off asks it
/// to leave through `myce leave --now`, which moves work that can save, requeues
/// the rest, and lets the worker exit. A personal install (`--personal`) never
/// starts at login, so after a restart nothing runs until the owner says so.
public struct WorkerService: Sendable {
    public static let label = "local.mycelium.worker"
    /// Every launchd job Mycelium runs on this Mac starts with this, including
    /// the per-attempt custodians that keep jobs alive across worker restarts.
    public static let labelPrefix = "local.mycelium."

    public var cli: MyceCLI?

    public init(cli: MyceCLI?) {
        self.cli = cli
    }

    public func read() async -> ServiceReading {
        let output = await MyceCLI.run(executable: Self.launchctl, arguments: ["list"], timeout: .seconds(10))
        return ServiceReading.parse(String(decoding: output.stdout, as: UTF8.self))
    }

    /// Starts the installed worker; nil on success, else a short reason.
    public func start() async -> String? {
        let target = "gui/\(getuid())/\(Self.label)"
        let output = await MyceCLI.run(executable: Self.launchctl, arguments: ["kickstart", target], timeout: .seconds(20))
        return output.status == 0 ? nil : output.message
    }

    /// Asks the worker to leave now; nil on success, else a short reason.
    public func leave() async -> String? {
        guard let cli else { return "The myce command isn't installed." }
        let output = await cli.run(["leave", "--now"], timeout: .seconds(60))
        return output.status == 0 ? nil : output.message
    }

    /// Reads `myce status --json`; nil when the fleet doesn't answer.
    public func status() async -> FleetStatus? {
        guard let cli else { return nil }
        let output = await cli.run(["status", "--json"], timeout: .seconds(10))
        guard output.status == 0 else { return nil }
        return try? MyceJSON.decoder().decode(FleetStatus.self, from: output.stdout)
    }

    static let launchctl = URL(filePath: "/bin/launchctl")
}

/// Mycelium's launchd jobs on this Mac, from `launchctl list`.
public struct ServiceReading: Equatable, Sendable {
    /// The worker's launch agent is loaded, so this Mac has a worker.
    public var installed: Bool
    /// The worker's process, while it runs.
    public var worker: Int32?
    /// Every running Mycelium process launchd started: the worker and any
    /// attempt custodians. Their descendants are the work this Mac lends.
    public var roots: [Int32]

    public init(installed: Bool, worker: Int32?, roots: [Int32]) {
        self.installed = installed
        self.worker = worker
        self.roots = roots
    }

    /// `launchctl list` prints `PID<TAB>Status<TAB>Label`, with `-` for a job
    /// that isn't running.
    public static func parse(_ text: String) -> ServiceReading {
        var reading = ServiceReading(installed: false, worker: nil, roots: [])
        for line in text.split(whereSeparator: \.isNewline) {
            let fields = line.split(separator: "\t", omittingEmptySubsequences: false)
            guard fields.count == 3, fields[2].hasPrefix(WorkerService.labelPrefix) else { continue }
            let pid = Int32(fields[0])
            if fields[2] == WorkerService.label {
                reading.installed = true
                reading.worker = pid
            }
            if let pid { reading.roots.append(pid) }
        }
        return reading
    }
}
