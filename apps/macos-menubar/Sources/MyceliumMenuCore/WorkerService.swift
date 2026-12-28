import Foundation

/// This Mac's installed worker, as launchd runs it. On starts it. Off signals
/// it: it stops its jobs, tells the fleet when it can, and exits, so Off works
/// with the fleet out of reach. A personal install (`--personal`) never
/// starts at login, so after a restart nothing runs until the owner says so.
public struct WorkerService: Sendable {
    public static let label = "local.mycelium.worker"
    /// Every launchd job Mycelium runs on this Mac starts with this, including
    /// the per-attempt custodians that keep jobs alive across worker restarts.
    public static let labelPrefix = "local.mycelium."

    public let cli: MyceCLI
    private let installer: MyceCLI
    private let base: URL
    private let label: String
    private let root: String

    public init(bundle: Bundle = .main) {
        #if DEBUG
        root = ProcessInfo.processInfo.environment["MYCE_MENU_TEST_ROOT"] ?? ""
        label = ProcessInfo.processInfo.environment["MYCE_MENU_TEST_LABEL"] ?? Self.label
        #else
        root = ""
        label = Self.label
        #endif
        let home = NSHomeDirectory()
        base = URL(filePath: root + home).appending(path: ".local/share/mycelium/worker")
        installer = MyceCLI(executable: bundle.bundleURL.appending(path: "Contents/Helpers/myce"))
        cli = MyceCLI(executable: base.appending(path: "myce"))
    }

    public func read() async -> ServiceReading {
        // The marker can outlive the settings; without them this Mac has to join again.
        guard FileManager.default.fileExists(atPath: base.appending(path: "personal-enrolled").path),
              FileManager.default.fileExists(atPath: config) else {
            return ServiceReading(installed: false, worker: nil, roots: [])
        }
        let output = await MyceCLI.run(executable: Self.launchctl, arguments: ["list"], timeout: .seconds(10))
        return ServiceReading.parse(String(decoding: output.stdout, as: UTF8.self), label: label)
    }

    /// Starts the installed worker; nil on success, else a short reason.
    public func start() async -> String? {
        let target = "gui/\(getuid())/\(label)"
        let output = await MyceCLI.run(executable: Self.launchctl, arguments: ["kickstart", target], timeout: .seconds(20))
        return output.status == 0 ? nil : output.message
    }

    /// Presses the worker's own switch: first Off, then Stop now, which also
    /// ends jobs that are still saving. Nil on success, else a short reason.
    public func off() async -> String? {
        let target = "gui/\(getuid())/\(label)"
        let output = await MyceCLI.run(executable: Self.launchctl, arguments: ["kill", "SIGUSR2", target], timeout: .seconds(20))
        return output.status == 0 ? nil : output.message
    }

    /// Reads `myce status --json`; nil when the fleet doesn't answer.
    public func status() async -> FleetStatus? {
        let output = await cli.run(["status", "--json", "--config", config], timeout: .seconds(10))
        guard output.status == 0 else { return nil }
        return try? MyceJSON.decoder().decode(FleetStatus.self, from: output.stdout)
    }

    /// Joins with a short code, reporting each step; nil on success.
    public func join(code: String, data: String, step: @escaping @Sendable (StepEvent) -> Void) async -> String? {
        let result = await installer.stream(["personal", "join", "--root", root, "--data", data],
                                            stdin: Data((code + "\n").utf8)) { line in
            if let e = StepEvent.parse(line) { step(e) }
        }
        return result.status == 0 ? nil : result.message
    }

    /// Whether a fleet answers on the local network.
    public func fleetNearby() async -> Bool? {
        let result = await installer.run(["personal", "discover", "--root", root], timeout: .seconds(15))
        guard result.status == 0 else { return nil }
        return String(decoding: result.stdout, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines) == "found"
    }

    public func move(to data: String) async -> String? {
        let result = await installer.run(["personal", "move", "--root", root, "--data", data], timeout: nil)
        return result.status == 0 ? nil : result.message
    }

    public var location: String {
        base.appending(path: "v7").resolvingSymlinksInPath().path
    }

    private var config: String { base.appending(path: "config.json").path }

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
    public static func parse(_ text: String, label: String = WorkerService.label) -> ServiceReading {
        var reading = ServiceReading(installed: false, worker: nil, roots: [])
        for line in text.split(whereSeparator: \.isNewline) {
            let fields = line.split(separator: "\t", omittingEmptySubsequences: false)
            guard fields.count == 3, fields[2].hasPrefix(WorkerService.labelPrefix) else { continue }
            let pid = Int32(fields[0])
            if fields[2] == label {
                reading.installed = true
                reading.worker = pid
            }
            if let pid, label == WorkerService.label || fields[2] == label { reading.roots.append(pid) }
        }
        return reading
    }
}
