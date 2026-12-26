import Foundation

/// Cumulative OS counters for one process at one moment.
public struct ProcessCounters: Equatable, Sendable {
    /// User plus system CPU time.
    public var cpuNanoseconds: UInt64
    /// GPU time the process's Metal clients accumulated.
    public var gpuNanoseconds: UInt64
    /// Physical footprint, as Activity Monitor's Memory column shows it.
    public var memoryBytes: UInt64

    public init(cpuNanoseconds: UInt64, gpuNanoseconds: UInt64, memoryBytes: UInt64) {
        self.cpuNanoseconds = cpuNanoseconds
        self.gpuNanoseconds = gpuNanoseconds
        self.memoryBytes = memoryBytes
    }
}

/// Counters for Mycelium's whole process tree, keyed by process ID.
public struct CounterSnapshot: Equatable, Sendable {
    public var at: TimeInterval
    public var processes: [Int32: ProcessCounters]
    public var gpuAvailable: Bool

    public init(at: TimeInterval, processes: [Int32: ProcessCounters], gpuAvailable: Bool = true) {
        self.at = at
        self.processes = processes
        self.gpuAvailable = gpuAvailable
    }
}

/// How much of this Mac Mycelium used between two snapshots.
public struct Usage: Equatable, Sendable {
    /// Logical cores busy with Mycelium's work.
    public var cpuCores: Double
    public var totalCores: Int
    /// Fraction of the GPU's time Mycelium's processes used.
    public var gpu: Double?
    public var memoryBytes: UInt64
    public var totalMemoryBytes: UInt64

    public init(cpuCores: Double, totalCores: Int, gpu: Double?, memoryBytes: UInt64, totalMemoryBytes: UInt64) {
        self.cpuCores = cpuCores
        self.totalCores = totalCores
        self.gpu = gpu
        self.memoryBytes = memoryBytes
        self.totalMemoryBytes = totalMemoryBytes
    }

    public static let zero = Usage(cpuCores: 0, totalCores: 1, gpu: 0, memoryBytes: 0, totalMemoryBytes: 1)

    public var cpu: Double { min(1, cpuCores / Double(max(1, totalCores))) }
    public var memory: Double { min(1, Double(memoryBytes) / Double(max(1, totalMemoryBytes))) }

    /// The share of this Mac that's lent: its busiest resource, since that's
    /// what the owner gives up.
    public var share: Double? { gpu.map { max(cpu, $0, memory) } }

    /// Time is counted per process across the interval. A process that ended
    /// takes its time with it, and one that started counts all its time, since
    /// it all fell inside the interval.
    public static func between(_ earlier: CounterSnapshot, _ later: CounterSnapshot, totalCores: Int, totalMemoryBytes: UInt64) -> Usage {
        let wall = later.at - earlier.at
        var cpu: UInt64 = 0, gpu: UInt64 = 0, memory: UInt64 = 0
        for (pid, now) in later.processes {
            let before = earlier.processes[pid]
            cpu += now.cpuNanoseconds - min(now.cpuNanoseconds, before?.cpuNanoseconds ?? 0)
            gpu += now.gpuNanoseconds - min(now.gpuNanoseconds, before?.gpuNanoseconds ?? 0)
            memory += now.memoryBytes
        }
        let seconds = wall > 0 ? wall : .infinity
        return Usage(
            cpuCores: Double(cpu) / 1e9 / seconds,
            totalCores: totalCores,
            gpu: earlier.gpuAvailable && later.gpuAvailable ? min(1, Double(gpu) / 1e9 / seconds) : nil,
            memoryBytes: memory,
            totalMemoryBytes: totalMemoryBytes)
    }
}

/// The last hour of the lent share, one point per sample.
public struct ShareHistory: Equatable, Sendable {
    public struct Point: Equatable, Sendable {
        public var at: Date
        public var share: Double?
        public init(at: Date, share: Double?) {
            self.at = at
            self.share = share
        }
    }

    public static let window: TimeInterval = 3600
    public private(set) var points: [Point] = []

    public init(points: [Point] = []) {
        self.points = points
    }

    public mutating func append(_ share: Double?, at: Date) {
        points.append(Point(at: at, share: share))
        let cutoff = at.addingTimeInterval(-Self.window)
        if let keep = points.firstIndex(where: { $0.at >= cutoff }), keep > 0 {
            points.removeFirst(keep)
        }
    }
}
