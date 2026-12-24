import Foundation
import MyceliumMenuCore
import MyceliumMenuUI
import Sparkle

/// Keeps the app at its fleet's version. Sparkle finds, downloads and verifies
/// an update; the popover shows it as ready, and one click swaps the app and
/// reopens it. The worker is a separate launchd job that the fleet upgrades,
/// so lending and its jobs carry on through an app update.
@MainActor
final class Updates: NSObject, SPUUpdaterDelegate {
    private let model: MenuModel
    private var controller: SPUStandardUpdaterController?
    private var install: (() -> Void)?

    init(model: MenuModel) {
        self.model = model
        super.init()
        guard Bundle.main.bundleURL.pathExtension == "app" else { return }
        controller = SPUStandardUpdaterController(startingUpdater: true, updaterDelegate: self, userDriverDelegate: nil)
        model.installUpdate = { [weak self] in self?.installNow() }
        model.lookForUpdate = { [weak self] in self?.controller?.updater.checkForUpdatesInBackground() }
    }

    private func installNow() {
        guard let install, !model.settingsBusy else { return }
        model.update = .installing
        install()
    }

    /// Before joining there is no fleet to match, so the newest release it is.
    func feedURLString(for updater: SPUUpdater) -> String? {
        #if DEBUG
        if let feed = ProcessInfo.processInfo.environment["MYCE_MENU_TEST_FEED"] { return feed }
        #endif
        return model.fleetRelease?.feed
    }

    func updater(_ updater: SPUUpdater, willInstallUpdateOnQuit item: SUAppcastItem,
                 immediateInstallationBlock install: @escaping () -> Void) -> Bool {
        self.install = install
        let notes = (item.itemDescription ?? "").split(whereSeparator: \.isNewline).map(String.init)
        model.update = .ready(notes: notes)
        return true
    }

    func updater(_ updater: SPUUpdater, didAbortWithError error: any Error) {
        let code = (error as NSError).code
        // Nothing newer, or no network: the next check settles both.
        guard code != Int(SUError.noUpdateError.rawValue), code != Int(SUError.appcastError.rawValue),
              code != Int(SUError.downloadError.rawValue) else { return }
        install = nil
        // Sparkle wraps a failed signature check in its installer's errors.
        let causes = sequence(first: error as NSError) { $0.userInfo[NSUnderlyingErrorKey] as? NSError }
        let refused = causes.contains { [Int(SUError.signatureError.rawValue), Int(SUError.validationError.rawValue)].contains($0.code) }
        model.update = .failed(refused ? "The download was damaged or isn't from Mycelium, so it wasn't used." : error.localizedDescription)
    }
}
