import Darwin
import Foundation
import IOKit
import IOKit.ps

/// Reads Mycelium's use of this Mac from OS counters: CPU time and memory
/// footprint from libproc, GPU time from the accelerator's per-client
/// `AppUsage` records. None of it needs elevated rights for the owner's own
/// processes.
public enum UsageReader {
    public static var totalCores: Int { ProcessInfo.processInfo.activeProcessorCount }
    public static var totalMemoryBytes: UInt64 { ProcessInfo.processInfo.physicalMemory }

    /// Counters for `roots` and every process descended from them.
    public static func snapshot(roots: [Int32], at: TimeInterval = ProcessInfo.processInfo.systemUptime) -> CounterSnapshot {
        snapshot(roots: roots, at: at, descendants: descendants(of:),
                 gpuCounters: gpuNanoseconds(for:), processCounters: processCounters)
    }

    static func snapshot(roots: [Int32], at: TimeInterval,
                         descendants: ([Int32]) -> Set<Int32>,
                         gpuCounters: (Set<Int32>) -> [Int32: UInt64]?,
                         processCounters: (Int32) -> ProcessCounters?) -> CounterSnapshot {
        let tree = descendants(roots)
        guard !tree.isEmpty else { return CounterSnapshot(at: at, processes: [:]) }
        let gpu = gpuCounters(tree)
        var processes: [Int32: ProcessCounters] = [:]
        for pid in tree {
            guard var counters = processCounters(pid) else { continue }
            counters.gpuNanoseconds = gpu?[pid] ?? 0
            processes[pid] = counters
        }
        return CounterSnapshot(at: at, processes: processes, gpuAvailable: gpu != nil)
    }

    private static func processCounters(_ pid: Int32) -> ProcessCounters? {
        var info = rusage_info_v4()
        let read = withUnsafeMutablePointer(to: &info) {
            $0.withMemoryRebound(to: rusage_info_t?.self, capacity: 1) {
                proc_pid_rusage(pid, RUSAGE_INFO_V4, $0)
            }
        }
        guard read == 0 else { return nil } // It exited between listing and reading.
        return ProcessCounters(
            cpuNanoseconds: nanoseconds(machTicks: info.ri_user_time + info.ri_system_time),
            gpuNanoseconds: 0,
            memoryBytes: info.ri_phys_footprint)
    }

    /// `roots` and all their descendants that are alive now.
    public static func descendants(of roots: [Int32]) -> Set<Int32> {
        guard !roots.isEmpty else { return [] }
        var children: [Int32: [Int32]] = [:]
        for pid in allProcesses() {
            var info = proc_bsdinfo()
            let size = Int32(MemoryLayout<proc_bsdinfo>.size)
            guard proc_pidinfo(pid, PROC_PIDTBSDINFO, 0, &info, size) == size else { continue }
            children[Int32(info.pbi_ppid), default: []].append(pid)
        }
        var found = Set<Int32>()
        var queue = roots
        while let pid = queue.popLast() {
            guard found.insert(pid).inserted else { continue }
            queue += children[pid] ?? []
        }
        return found
    }

    /// True when this Mac has an internal battery.
    public static var isLaptop: Bool {
        guard let info = IOPSCopyPowerSourcesInfo()?.takeRetainedValue(),
              let sources = IOPSCopyPowerSourcesList(info)?.takeRetainedValue() as? [CFTypeRef]
        else { return false }
        return sources.contains { source in
            let description = IOPSGetPowerSourceDescription(info, source)?.takeUnretainedValue() as? [String: Any]
            return description?[kIOPSTypeKey] as? String == kIOPSInternalBatteryType
        }
    }

    private static func allProcesses() -> [Int32] {
        let count = proc_listallpids(nil, 0)
        guard count > 0 else { return [] }
        // Leave room for processes that start between the two calls.
        var pids = [Int32](repeating: 0, count: Int(count) + 64)
        let filled = pids.withUnsafeMutableBytes { proc_listallpids($0.baseAddress, Int32($0.count)) }
        return Array(pids.prefix(Int(max(0, filled))))
    }

    /// Accumulated GPU time per process. Each Metal client of the accelerator
    /// names its creating process and keeps `accumulatedGPUTime` in nanoseconds.
    private static func gpuNanoseconds(for pids: Set<Int32>) -> [Int32: UInt64]? {
        var iterator: io_iterator_t = 0
        guard IOServiceGetMatchingServices(kIOMainPortDefault, IOServiceMatching("IOAccelerator"), &iterator) == KERN_SUCCESS else { return nil }
        defer { IOObjectRelease(iterator) }
        var totals: [Int32: UInt64] = [:]
        var foundAccelerator = false
        while case let accelerator = IOIteratorNext(iterator), accelerator != 0 {
            defer { IOObjectRelease(accelerator) }
            foundAccelerator = true
            var clients: io_iterator_t = 0
            guard IORegistryEntryGetChildIterator(accelerator, kIOServicePlane, &clients) == KERN_SUCCESS else { return nil }
            defer { IOObjectRelease(clients) }
            while case let client = IOIteratorNext(clients), client != 0 {
                defer { IOObjectRelease(client) }
                guard let creator = property(client, "IOUserClientCreator") as? String,
                      let pid = creatorPID(creator), pids.contains(pid)
                else { continue }
                guard let usage = property(client, "AppUsage") as? [[String: Any]] else { return nil }
                for record in usage {
                    guard let time = record["accumulatedGPUTime"] as? NSNumber else { return nil }
                    totals[pid, default: 0] += time.uint64Value
                }
            }
        }
        return foundAccelerator ? totals : nil
    }

    /// "pid 1234, name" → 1234.
    static func creatorPID(_ creator: String) -> Int32? {
        guard creator.hasPrefix("pid ") else { return nil }
        return Int32(creator.dropFirst(4).prefix { $0.isNumber })
    }

    private static func property(_ entry: io_registry_entry_t, _ key: String) -> Any? {
        IORegistryEntryCreateCFProperty(entry, key as CFString, kCFAllocatorDefault, 0)?.takeRetainedValue()
    }

    /// rusage CPU times are Mach ticks; the timebase makes them nanoseconds
    /// (1:1 on Intel, 125:3 on Apple silicon).
    static func nanoseconds(machTicks: UInt64) -> UInt64 {
        machTicks * UInt64(timebase.numer) / UInt64(timebase.denom)
    }

    private static let timebase: mach_timebase_info_data_t = {
        var info = mach_timebase_info_data_t()
        mach_timebase_info(&info)
        return info
    }()
}
