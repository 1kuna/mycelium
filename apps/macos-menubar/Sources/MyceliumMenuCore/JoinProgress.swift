import Foundation

/// One line of `myce personal join` progress.
public struct StepEvent: Decodable, Equatable, Sendable {
    public var step: String
    public var state: String
    public var detail: String?
    public var done: Int64?
    public var total: Int64?

    public init(step: String, state: String, detail: String? = nil, done: Int64? = nil, total: Int64? = nil) {
        self.step = step
        self.state = state
        self.detail = detail
        self.done = done
        self.total = total
    }

    /// Nil for any line that isn't a step.
    public static func parse(_ line: String) -> StepEvent? {
        try? JSONDecoder().decode(StepEvent.self, from: Data(line.utf8))
    }
}

/// A join step as the app shows it.
public struct JoinStep: Equatable, Identifiable, Sendable {
    public enum State: String, Sendable { case waiting, running, done, failed }

    public var id: String
    public var title: String
    public var state: State = .waiting
    public var detail = ""
    /// 0...1 when the step measures its progress.
    public var fraction: Double?
    public var started: Date?
    public var finished: Date?

    public init(id: String, title: String) {
        self.id = id
        self.title = title
    }

    public func elapsed(at now: Date) -> TimeInterval? {
        started.map { (finished ?? now).timeIntervalSince($0) }
    }
}

/// The steps of joining this Mac, updated from `myce` progress lines.
public struct JoinProgress: Equatable, Sendable {
    public var steps: [JoinStep]

    public static let mac = JoinProgress(steps: [
        JoinStep(id: "find", title: "Find the fleet"),
        JoinStep(id: "verify", title: "Verify the join code"),
        JoinStep(id: "install", title: "Install the worker"),
        JoinStep(id: "register", title: "Register this Mac with the fleet"),
    ])

    public var failed: Bool { steps.contains { $0.state == .failed } }
    /// The code was accepted, so a retry needs no new code.
    public var claimed: Bool { steps.contains { $0.id == "verify" && $0.state == .done } }

    public mutating func apply(_ e: StepEvent, at now: Date = .now) {
        guard let i = steps.firstIndex(where: { $0.id == e.step }), let state = JoinStep.State(rawValue: e.state) else { return }
        var s = steps[i]
        if s.started == nil { s.started = now }
        if state == .done || state == .failed { s.finished = now }
        s.state = state
        s.detail = e.detail ?? (state == .done ? "" : s.detail)
        s.fraction = (e.total ?? 0) > 0 ? Double(e.done ?? 0) / Double(e.total!) : nil
        steps[i] = s
    }

    /// Marks the running step failed when `myce` exits with an error it did
    /// not attribute to a step.
    public mutating func fail(_ message: String, at now: Date = .now) {
        guard !failed else { return }
        let id = steps.first { $0.state == .running }?.id ?? steps.first { $0.state == .waiting }?.id
        if let id { apply(StepEvent(step: id, state: "failed", detail: message), at: now) }
    }
}
