import Foundation

/// Reads this Mac's lending state through `myce`, and runs Not now and Lend
/// again through the supported host drain and resume commands.
public struct LendingReader: Sendable {
    public var cli: MyceCLI?
    /// An explicit host (MYCE_MENUBAR_HOST or the `host` default), else nil.
    public var hostOverride: String?
    public var hostname: String

    public init(cli: MyceCLI?, hostOverride: String?, hostname: String = LendingReader.systemHostname()) {
        self.cli = cli
        self.hostOverride = hostOverride?.nonEmpty
        self.hostname = hostname
    }

    public func read() async -> LendingSummary {
        guard let cli else { return LendingSummary(state: .notJoined(.noCommand), jobs: [], statusPage: nil, host: nil) }
        let statusOutput = await cli.run(["status", "--json"], timeout: Self.timeout)
        let fleet: FleetStatus
        switch Self.decodeFleet(statusOutput) {
        case .success(let value): fleet = value
        case .failure(let failure): return LendingSummary(state: failure.state, jobs: [], statusPage: nil, host: nil)
        }
        let (host, source) = resolveHost(fleet)
        let hostOutput = await cli.run(["host", "status", host], timeout: Self.timeout)
        // `host status` exits non-zero for an unhealthy host but still prints it.
        let hostStatus = try? MyceJSON.decoder().decode(HostStatus.self, from: hostOutput.stdout)
        var summary = LendingMapper.summary(fleet: fleet, host: hostStatus, hostSource: source)
        summary.host = host
        return summary
    }

    /// A reading the queue doesn't answer in this long counts as unreachable;
    /// the next poll tries again.
    static let timeout: Duration = .seconds(10)

    public func perform(_ action: ToggleAction, host: String) async -> String? {
        guard let cli else { return "The myce command isn't installed." }
        let output: MyceCLI.Output
        switch action {
        case .notNow:
            output = await cli.run(["host", "drain", host, "--reason", LendingMapper.notNowReason])
        case .lendAgain:
            output = await cli.run(["host", "resume", host])
        }
        return output.status == 0 ? nil : output.message
    }

    func resolveHost(_ fleet: FleetStatus) -> (String, HostSource) {
        if let hostOverride { return (hostOverride, .override) }
        if let installed = fleet.local?.host?.nonEmpty { return (installed, .installed) }
        return (hostname, .hostname)
    }

    /// Maps `myce status --json` output to the fleet view, or to the state a
    /// failure means for the owner.
    public static func decodeFleet(_ output: MyceCLI.Output) -> Result<FleetStatus, FleetReadFailure> {
        if output.status == 0, let fleet = try? MyceJSON.decoder().decode(FleetStatus.self, from: output.stdout) {
            return .success(fleet)
        }
        if output.timedOut {
            return .failure(FleetReadFailure(.offline(.queueUnreachable("The fleet didn't answer within 10 seconds."))))
        }
        let message = output.message
        let lower = output.stderr.lowercased()
        if lower.contains("cannot read installed config") || lower.contains("use --config") {
            return .failure(FleetReadFailure(.notJoined(.noWorker)))
        }
        return .failure(FleetReadFailure(.offline(.queueUnreachable(message))))
    }

    /// The same name Go's os.Hostname reports, which an installed worker uses
    /// as its host by default.
    public static func systemHostname() -> String {
        var buffer = [CChar](repeating: 0, count: 256)
        guard gethostname(&buffer, buffer.count) == 0 else { return ProcessInfo.processInfo.hostName }
        return String(decoding: buffer.prefix { $0 != 0 }.map { UInt8(bitPattern: $0) }, as: UTF8.self)
    }
}

public struct FleetReadFailure: Error, Equatable, Sendable {
    public var state: LendingState
    public init(_ state: LendingState) { self.state = state }
}
