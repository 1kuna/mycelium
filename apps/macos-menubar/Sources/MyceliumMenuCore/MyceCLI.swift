import Foundation

/// How the app talks to Mycelium: the installed `myce` command and its JSON
/// output, plus launchd for the worker service. The app never reads
/// Mycelium's config files, tokens or database; `myce` resolves its own
/// authority.
public struct MyceCLI: Sendable {
    public var executable: URL

    public init(executable: URL) {
        self.executable = executable
    }

    public struct Output: Sendable {
        public var status: Int32
        public var stdout: Data
        public var stderr: String
        public var timedOut: Bool

        /// The first non-empty line of stderr, for a short error message.
        public var message: String {
            stderr.split(whereSeparator: \.isNewline)
                .map { $0.trimmingCharacters(in: .whitespaces) }
                .last { !$0.isEmpty && !$0.hasPrefix("20") } ?? (timedOut ? "timed out" : "exit \(status)")
        }
    }

    public func run(_ arguments: [String], stdin: Data? = nil, timeout: Duration? = .seconds(20)) async -> Output {
        await Self.run(executable: executable, arguments: arguments, stdin: stdin, timeout: timeout)
    }

    public static func run(executable: URL, arguments: [String], stdin: Data? = nil, timeout: Duration?) async -> Output {
        let process = Process()
        process.executableURL = executable
        process.arguments = arguments
        var environment = ProcessInfo.processInfo.environment.filter { !$0.key.hasPrefix("MYCE_") }
        environment["PATH"] = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
        process.environment = environment
        let out = Pipe(), err = Pipe()
        process.standardOutput = out
        process.standardError = err
        let input = Pipe()
        process.standardInput = stdin == nil ? FileHandle.nullDevice : input
        let box = ProcessBox(process)
        return await withCheckedContinuation { continuation in
            process.terminationHandler = { _ in }
            do {
                try process.run()
            } catch {
                continuation.resume(returning: Output(status: -1, stdout: Data(), stderr: error.localizedDescription, timedOut: false))
                return
            }
            if let stdin {
                let writer = input.fileHandleForWriting
                try? writer.write(contentsOf: stdin)
                try? writer.close()
            }
            let timer = timeout.map { duration in
                Task.detached {
                    try? await Task.sleep(for: duration)
                    if !Task.isCancelled { box.timeOut() }
                }
            }
            // Read both pipes to the end before waiting, so large output never
            // fills a pipe and stalls the child.
            DispatchQueue.global(qos: .utility).async {
                let group = DispatchGroup()
                nonisolated(unsafe) var stdout = Data(), stderr = Data()
                group.enter()
                DispatchQueue.global(qos: .utility).async {
                    stdout = (try? out.fileHandleForReading.readToEnd()) ?? Data()
                    group.leave()
                }
                stderr = (try? err.fileHandleForReading.readToEnd()) ?? Data()
                group.wait()
                box.process.waitUntilExit()
                timer?.cancel()
                continuation.resume(returning: Output(
                    status: box.process.terminationStatus,
                    stdout: stdout,
                    stderr: String(decoding: stderr, as: UTF8.self),
                    timedOut: box.didTimeOut))
            }
        }
    }
}

extension MyceCLI {
    /// Runs `myce` and hands each stdout line to `line` as it arrives.
    /// stdout in the result is empty; stderr is collected as usual.
    public func stream(_ arguments: [String], stdin: Data?, line: @escaping @Sendable (String) -> Void) async -> Output {
        let process = Process()
        process.executableURL = executable
        process.arguments = arguments
        var environment = ProcessInfo.processInfo.environment.filter { !$0.key.hasPrefix("MYCE_") }
        environment["PATH"] = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
        process.environment = environment
        let out = Pipe(), err = Pipe(), input = Pipe()
        process.standardOutput = out
        process.standardError = err
        process.standardInput = stdin == nil ? FileHandle.nullDevice : input
        do {
            try process.run()
        } catch {
            return Output(status: -1, stdout: Data(), stderr: error.localizedDescription, timedOut: false)
        }
        if let stdin {
            try? input.fileHandleForWriting.write(contentsOf: stdin)
            try? input.fileHandleForWriting.close()
        }
        let box = ProcessBox(process)
        let errors = Task.detached { (try? err.fileHandleForReading.readToEnd()) ?? Data() }
        do {
            for try await text in out.fileHandleForReading.bytes.lines { line(text) }
        } catch {}
        let stderr = await errors.value
        await Task.detached { box.process.waitUntilExit() }.value
        return Output(status: box.process.terminationStatus, stdout: Data(),
                      stderr: String(decoding: stderr, as: UTF8.self), timedOut: false)
    }
}

/// Process isn't Sendable; this box confines the few cross-thread touches.
private final class ProcessBox: @unchecked Sendable {
    let process: Process
    private let lock = NSLock()
    private var timedOut = false
    init(_ process: Process) { self.process = process }
    var didTimeOut: Bool { lock.withLock { timedOut } }
    func timeOut() {
        lock.withLock { timedOut = true }
        if process.isRunning { process.terminate() }
    }
}
