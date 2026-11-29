import AppKit
import MyceliumMenuCore
import SwiftUI

@main
struct MyceliumMenuBarApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var delegate
    @State private var model = MenuModel()

    var body: some Scene {
        MenuBarExtra {
            MenuContent()
                .environment(model)
        } label: {
            MenuBarIcon(summary: model.summary)
        }
        .menuBarExtraStyle(.window)

        Window("Join This Mac", id: JoinView.windowID) {
            JoinView()
                .environment(model)
        }
        .windowResizability(.contentSize)
        .windowStyle(.hiddenTitleBar)
        .defaultPosition(.center)
    }
}

/// The glyph in the menu bar, with a job count beside it when one matters.
struct MenuBarIcon: View {
    var summary: LendingSummary

    var body: some View {
        let style = StateStyle(summary.state)
        HStack(spacing: 3) {
            Image(systemName: style.symbol)
            if let count = style.count {
                Text("\(count)")
                    .monospacedDigit()
            }
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel("Mycelium: \(summary.title)")
        .help("Mycelium: \(summary.title)")
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        // No Dock icon, even when run outside the app bundle.
        NSApp.setActivationPolicy(.accessory)
        LoginItem.registerOnFirstLaunch()
    }
}
