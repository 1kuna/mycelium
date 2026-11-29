import Foundation
import MyceliumMenuCore
import Observation
import ServiceManagement

/// Polls `myce` every few seconds (faster while the menu is open) and runs
/// the owner's actions. All state the views read lives here.
@MainActor
@Observable
final class MenuModel {
    private(set) var summary: LendingSummary = .checking
    private(set) var busy = false
    private(set) var actionError: String?
    private(set) var opensAtLogin = LoginItem.isEnabled

    var menuOpen = false {
        didSet {
            guard menuOpen != oldValue else { return }
            opensAtLogin = LoginItem.isEnabled
            if menuOpen { refreshSoon() }
        }
    }

    private var reader: LendingReader
    private var loop: Task<Void, Never>?
    private var reading = false

    init() {
        let environment = ProcessInfo.processInfo.environment
        let override = environment["MYCE_MENUBAR_HOST"] ?? UserDefaults.standard.string(forKey: "host")
        reader = LendingReader(cli: MyceCLI.locate(environment: environment), hostOverride: override)
        start()
    }

    func start() {
        guard loop == nil else { return }
        loop = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { return }
                await self.refresh()
                // Five seconds keeps CPU negligible; two while the owner is looking.
                try? await Task.sleep(for: self.menuOpen ? .seconds(2) : .seconds(5))
            }
        }
    }

    func refreshSoon() {
        Task { await refresh() }
    }

    func refresh() async {
        guard !reading else { return }
        reading = true
        defer { reading = false }
        if reader.cli == nil {
            // A join may have just installed `myce`; look again.
            reader.cli = MyceCLI.locate()
        }
        let reader = self.reader
        let next = await reader.read()
        if !busy { summary = next }
    }

    /// The switch in the header: on lends this Mac, off is Not now.
    func setLending(_ lend: Bool) {
        guard !busy, let host = summary.host, let action = summary.toggle else { return }
        guard (action == .lendAgain) == lend else { return }
        busy = true
        actionError = nil
        // Respond at once; the next reading confirms or corrects it.
        let previous = summary
        summary.state = lend ? .lending(running: summary.jobs.filter { $0.phase != .frozen }.count)
            : .notNow(finishing: summary.jobs.filter { $0.phase != .frozen }.count)
        let reader = self.reader
        Task {
            let failure = await reader.perform(action, host: host)
            if let failure {
                summary = previous
                actionError = lend ? "Couldn't lend this Mac: \(failure)" : "Couldn't pause lending: \(failure)"
            }
            busy = false
            await refresh()
        }
    }

    func setOpensAtLogin(_ on: Bool) {
        do {
            try LoginItem.set(on)
            actionError = nil
        } catch {
            actionError = "Couldn't change Open at Login: \(error.localizedDescription)"
        }
        opensAtLogin = LoginItem.isEnabled
    }
}

/// Launch at login through SMAppService. It needs the app bundle, so a bare
/// `swift run` reports it as off.
enum LoginItem {
    static var isEnabled: Bool { SMAppService.mainApp.status == .enabled }

    static func set(_ on: Bool) throws {
        if on {
            try SMAppService.mainApp.register()
        } else {
            try SMAppService.mainApp.unregister()
        }
    }

    /// Opens at login by default, once; afterwards the owner's choice stands.
    static func registerOnFirstLaunch() {
        let key = "registeredLoginItem"
        guard Bundle.main.bundleURL.pathExtension == "app",
              !UserDefaults.standard.bool(forKey: key) else { return }
        if (try? SMAppService.mainApp.register()) != nil {
            UserDefaults.standard.set(true, forKey: key)
        }
    }
}
