import Foundation

/// The part of `myce status --json` the app reads. Missing fields decode as
/// empty and unknown fields are ignored, so the previous or next CLI release
/// still decodes.
public struct FleetStatus: Decodable, Sendable, Equatable {
    public var jobs: [Job]
    public var machines: [Machine]
    public var local: Local?
    /// The version the fleet runs.
    public var queueRelease: String?

    public struct Job: Decodable, Sendable, Equatable {
        public var id: String
        public var name: String
        public var project: String
        public var state: String
        public var machine: String?
        public var since: Date?

        public init(id: String, name: String = "", project: String = "", state: String, machine: String?, since: Date? = nil) {
            self.id = id
            self.name = name
            self.project = project
            self.state = state
            self.machine = machine
            self.since = since
        }

        enum CodingKeys: String, CodingKey { case id, name, project, state, machine, since }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decode(String.self, forKey: .id)
            name = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
            project = try c.decodeIfPresent(String.self, forKey: .project) ?? ""
            state = try c.decodeIfPresent(String.self, forKey: .state) ?? ""
            machine = try c.decodeIfPresent(String.self, forKey: .machine)
            since = try c.decodeIfPresent(Date.self, forKey: .since)
        }
    }

    public struct Machine: Decodable, Sendable, Equatable {
        public var id: String
        public var state: String?
        public var detail: String?

        public init(id: String, state: String?, detail: String? = nil) {
            self.id = id
            self.state = state
            self.detail = detail
        }
    }

    /// Filled by the CLI on this machine: the queue whose root serves the web
    /// status page, and the host the installed worker reports as.
    public struct Local: Decodable, Sendable, Equatable {
        public var queue: String?
        public var host: String?
    }

    enum CodingKeys: String, CodingKey { case jobs, machines = "hyphas", local, queueRelease = "queue_release" }

    public init(jobs: [Job] = [], machines: [Machine] = [], local: Local? = nil, queueRelease: String? = nil) {
        self.jobs = jobs
        self.machines = machines
        self.local = local
        self.queueRelease = queueRelease
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        jobs = try c.decodeIfPresent([Job].self, forKey: .jobs) ?? []
        machines = try c.decodeIfPresent([Machine].self, forKey: .machines) ?? []
        local = try c.decodeIfPresent(Local.self, forKey: .local)
        queueRelease = try c.decodeIfPresent(String.self, forKey: .queueRelease)
    }

    /// Jobs running on this Mac, oldest first. An installed Mac worker's name
    /// is its host ID (Linux card instances are the only exception), so the
    /// host the CLI reports names this Mac's machine.
    public func localJobs() -> [LocalJob] {
        guard let host = local?.host, !host.isEmpty else { return [] }
        return jobs
            .filter { $0.machine == host && ($0.state == "running" || $0.state == "stopping") }
            .map { LocalJob(id: $0.id, name: $0.name.isEmpty ? $0.id : $0.name, project: $0.project, since: $0.since) }
            .sorted { ($0.since ?? .distantFuture, $0.id) < ($1.since ?? .distantFuture, $1.id) }
    }

    /// How the fleet sees this Mac while its worker runs. A worker that just
    /// started is still "leaving" from the last Off until its first check-in.
    public var link: FleetLink {
        guard let host = local?.host, let mac = machines.first(where: { $0.id == host }) else { return .connecting }
        switch mac.state {
        case "idle", "busy": return .ready
        case "off": return mac.detail?.hasPrefix("off: leaving") == true ? .connecting : .paused
        default: return .connecting
        }
    }

    /// The fleet's web status page: the queue's root, without credentials.
    public var statusPage: URL? {
        guard let queue = local?.queue, let url = URL(string: queue),
              let scheme = url.scheme?.lowercased(), scheme == "http" || scheme == "https",
              url.host != nil, url.user == nil, url.password == nil
        else { return nil }
        return url.appending(path: "/")
    }
}

/// A job on this Mac, without internals.
public struct LocalJob: Equatable, Sendable, Identifiable {
    public var id: String
    public var name: String
    public var project: String
    public var since: Date?

    public init(id: String, name: String, project: String, since: Date?) {
        self.id = id
        self.name = name
        self.project = project
        self.since = since
    }
}

public enum MyceJSON {
    /// Go writes RFC 3339 with 0–9 fractional digits and a zone offset.
    public static func decoder() -> JSONDecoder {
        let d = JSONDecoder()
        d.dateDecodingStrategy = .custom { decoder in
            let c = try decoder.singleValueContainer()
            let text = try c.decode(String.self)
            guard let date = parseDate(text) else {
                throw DecodingError.dataCorruptedError(in: c, debugDescription: "not an RFC 3339 time: \(text)")
            }
            return date
        }
        return d
    }

    public static func parseDate(_ text: String) -> Date? {
        var whole = text
        var fraction = 0.0
        if let dot = text.firstIndex(of: ".") {
            let digits = text[text.index(after: dot)...].prefix { $0.isNumber }
            fraction = Double("0." + digits) ?? 0
            whole = String(text[..<dot]) + String(text[text.index(after: dot)...].dropFirst(digits.count))
        }
        guard let base = try? Date(whole, strategy: .iso8601) else { return nil }
        return base.addingTimeInterval(fraction)
    }
}
