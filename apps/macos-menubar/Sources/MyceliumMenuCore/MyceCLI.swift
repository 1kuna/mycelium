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

    /// Finds `myce`: MYCE_BIN, then PATH, then the usual install folders.
    /// GUI apps start with a minimal PATH, so the folders are checked too.
    public static func locate(environment: [String: String] = ProcessInfo.processInfo.environment,
                              fileManager: FileManager = .default) -> MyceCLI? {
        if let explicit = environment["MYCE_BIN"]?.nonEmpty {
            return fileManager.isExecutableFile(atPath: explicit) ? MyceCLI(executable: URL(filePath: explicit)) : nil
        }
        let home = fileManager.homeDirectoryForCurrentUser.path
        var folders = (environment["PATH"] ?? "").split(separator: ":").map(String.init)
        folders += ["\(home)/.local/bin", "/opt/homebrew/bin", "/usr/local/bin"]
        for folder in folders where !folder.isEmpty {
            let path = (folder as NSString).appendingPathComponent("myce")
            if fileManager.isExecutableFile(atPath: path) {
                return MyceCLI(executable: URL(filePath: path))
            }
        }
        return nil
    }

    public func run(_ arguments: [String], timeout: Duration = .seconds(20)) async -> Output {
        await Self.run(executable: executable, arguments: arguments, timeout: timeout)
    }

    public static func run(executable: URL, arguments: [String], stdin: Data? = nil, timeout: Duration) async -> Output {
        let process = Process()
        process.executableURL = executable
        process.arguments = arguments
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
            let timer = Task.detached {
                try? await Task.sleep(for: timeout)
                if !Task.isCancelled { box.timeOut() }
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
                timer.cancel()
                continuation.resume(returning: Output(
                    status: box.process.terminationStatus,
                    stdout: stdout,
                    stderr: String(decoding: stderr, as: UTF8.self),
                    timedOut: box.didTimeOut))
            }
        }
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

extension String {
    var nonEmpty: String? {
        let t = trimmingCharacters(in: .whitespacesAndNewlines)
        return t.isEmpty ? nil : t
    }
}
