import AppKit
import MyceliumMenuUI
import ServiceManagement
import SwiftUI

@main
struct MyceliumMenuBarApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var delegate
    @State private var model = MenuModel()

    var body: some Scene {
        MenuBarExtra {
            PopoverView(state: model.state, choose: model.choose, quit: { NSApp.terminate(nil) })
                .fitsWindowHeight()
                .onAppear { model.menuOpen = true }
                .onDisappear { model.menuOpen = false }
        } label: {
            MenuBarLabel(phase: model.phase, share: model.usage.share)
        }
        .menuBarExtraStyle(.window)
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        // No Dock icon, even when run outside the app bundle.
        NSApp.setActivationPolicy(.accessory)
        // The app opens at login so the switch is there; the worker doesn't.
        // Register once; afterwards the owner's choice in System Settings stands.
        let key = "registeredLoginItem"
        if Bundle.main.bundleURL.pathExtension == "app", !UserDefaults.standard.bool(forKey: key),
           (try? SMAppService.mainApp.register()) != nil {
            UserDefaults.standard.set(true, forKey: key)
        }
    }
}
