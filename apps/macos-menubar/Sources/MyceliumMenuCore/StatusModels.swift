import Foundation

// The subset of `myce` JSON the menu reads. Every field is optional or
// defaulted so a newer or older CLI never breaks decoding; unknown fields are
// ignored.

/// `myce status --json`: the compact fleet view.
public struct FleetStatus: Decodable, Sendable, Equatable {
    public var hyphas: [Hypha]
    public var jobs: [Job]
    public var local: Local?

    public struct Hypha: Decodable, Sendable, Equatable {
        public var id: String
        public var availability: String
        public var running: Int
    }

    public struct Job: Decodable, Sendable, Equatable {
        public var id: String
        public var name: String
        public var project: String
        public var state: String
        public var machine: String?
        public var since: Date?
        public var reason: String?
    }

    /// Filled by the CLI on this machine: the queue whose root serves the web
    /// status page, and the host this Mac's installed worker reports as.
    public struct Local: Decodable, Sendable, Equatable {
        public var queue: String?
        public var host: String?
    }

    enum CodingKeys: String, CodingKey { case hyphas, jobs, local }

    public init(hyphas: [Hypha] = [], jobs: [Job] = [], local: Local? = nil) {
        self.hyphas = hyphas
        self.jobs = jobs
        self.local = local
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        hyphas = try c.decodeIfPresent([Hypha].self, forKey: .hyphas) ?? []
        jobs = try c.decodeIfPresent([Job].self, forKey: .jobs) ?? []
        local = try c.decodeIfPresent(Local.self, forKey: .local)
    }
}

extension FleetStatus.Hypha {
    enum CodingKeys: String, CodingKey { case id, availability, running }
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        availability = try c.decodeIfPresent(String.self, forKey: .availability) ?? ""
        running = try c.decodeIfPresent(Int.self, forKey: .running) ?? 0
    }
}

extension FleetStatus.Job {
    enum CodingKeys: String, CodingKey { case id, name, project, state, machine, since, reason }
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? ""
        project = try c.decodeIfPresent(String.self, forKey: .project) ?? ""
        state = try c.decodeIfPresent(String.self, forKey: .state) ?? ""
        machine = try c.decodeIfPresent(String.self, forKey: .machine)
        since = try c.decodeIfPresent(Date.self, forKey: .since)
        reason = try c.decodeIfPresent(String.self, forKey: .reason)
    }
}

/// `myce host status HOST`: queue maintenance policy and the workers on one
/// physical host.
public struct HostStatus: Decodable, Sendable, Equatable {
    public var host: String
    public var policy: Policy
    public var workers: [Worker]

    public struct Policy: Decodable, Sendable, Equatable {
        /// "enabled", "drained" or "disabled".
        public var mode: String
        public var reason: String?
        public init(mode: String, reason: String? = nil) {
            self.mode = mode
            self.reason = reason
        }
    }

    public struct Worker: Decodable, Sendable, Equatable {
        public var fresh: Bool
        public var machine: Machine
        public init(fresh: Bool, machine: Machine) {
            self.fresh = fresh
            self.machine = machine
        }
    }

    public struct Machine: Decodable, Sendable, Equatable {
        public var id: String
        public var gone: Bool
        public var leaving: Bool
        public var availability: Availability?
        /// Why the queue isn't placing new work here, e.g. "host_memory_pressure".
        public var admissionReason: String?

        enum CodingKeys: String, CodingKey { case id, gone, leaving, admissionReason = "admission_reason", capabilityProfile = "capability_profile" }
        enum ProfileKeys: String, CodingKey { case availability }

        public init(id: String, gone: Bool = false, leaving: Bool = false, availability: Availability? = nil, admissionReason: String? = nil) {
            self.id = id
            self.gone = gone
            self.leaving = leaving
            self.availability = availability
            self.admissionReason = admissionReason
        }
        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decode(String.self, forKey: .id)
            gone = try c.decodeIfPresent(Bool.self, forKey: .gone) ?? false
            leaving = try c.decodeIfPresent(Bool.self, forKey: .leaving) ?? false
            admissionReason = try c.decodeIfPresent(String.self, forKey: .admissionReason)
            if c.contains(.capabilityProfile), try !c.decodeNil(forKey: .capabilityProfile) {
                let p = try c.nestedContainer(keyedBy: ProfileKeys.self, forKey: .capabilityProfile)
                availability = try p.decodeIfPresent(Availability.self, forKey: .availability)
            }
        }
    }

    /// The worker's owner-presence, power and heat decision.
    public struct Availability: Decodable, Sendable, Equatable {
        public var available: Bool
        public var reason: String?
        public init(available: Bool, reason: String? = nil) {
            self.available = available
            self.reason = reason
        }
    }

    enum CodingKeys: String, CodingKey { case host, policy, workers }

    public init(host: String, policy: Policy, workers: [Worker]) {
        self.host = host
        self.policy = policy
        self.workers = workers
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        host = try c.decodeIfPresent(String.self, forKey: .host) ?? ""
        policy = try c.decodeIfPresent(Policy.self, forKey: .policy) ?? Policy(mode: "enabled")
        workers = try c.decodeIfPresent([Worker].self, forKey: .workers) ?? []
    }
}

extension HostStatus.Worker {
    enum CodingKeys: String, CodingKey { case fresh, machine }
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        fresh = try c.decodeIfPresent(Bool.self, forKey: .fresh) ?? false
        machine = try c.decode(HostStatus.Machine.self, forKey: .machine)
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
