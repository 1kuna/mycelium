import AppKit
import MyceliumMenuUI
import ServiceManagement
import SwiftUI

@main
struct MyceliumMenuBarApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var delegate
    @State private var model = MenuModel()
    @State private var code = ""
    @State private var dataParent = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
    private let folder = "Mycelium Worker Data"

    var body: some Scene {
        MenuBarExtra {
            Group {
                if model.phase == .notSetUp {
                    enrollment
                } else {
                    PopoverView(state: model.state, choose: model.choose, quit: { model.quit { NSApp.terminate(nil) } },
                                stopNow: model.stopNow,
                                changeStorage: changeStorage)
                }
            }
            .fitsWindowHeight()
            .onAppear { model.menuOpen = true }
            .onDisappear { model.menuOpen = false }
        } label: {
            MenuBarLabel(phase: model.phase, share: model.usage.share)
        }
        .menuBarExtraStyle(.window)
    }

    private var enrollment: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Join Mycelium").font(.headline)
            Text(nearby)
                .font(.subheadline)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
            if model.joining?.claimed != true {
                TextField("Join code (XXXX-XXXX-XXXX)", text: $code)
                    .font(.system(size: 15, design: .monospaced))
                    .disabled(model.settingsBusy)
                Button("Choose storage folder…") { chooseFolder { dataParent = $0 } }
                    .disabled(model.settingsBusy)
                Text(dataParent.appending(path: folder).path)
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
            }
            if let joining = model.joining {
                JoinStepsView(progress: joining)
                    .padding(.vertical, 4)
            } else if let error = model.error {
                Text(error).font(.caption).foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
            }
            Button(model.settingsBusy ? "Joining…" : model.joining?.failed == true ? "Try again" : "Join") {
                let typed = code
                let path = dataParent.appending(path: folder).path
                Task {
                    await model.join(code: typed, data: path)
                    if model.joining == nil { code = "" }
                }
            }
            .keyboardShortcut(.defaultAction)
            .disabled(model.settingsBusy || model.joining?.claimed != true && code.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
        }
        .padding(16)
        .frame(width: PopoverView.width)
        .task { await model.lookForFleet() }
    }

    private var nearby: String {
        switch model.fleetNearby {
        case true?: "A Mycelium fleet is on this network. Enter the code from myce invite --app."
        case false?: "No fleet answered on this network. Ask for a code with an address (myce invite --app --queue HOST)."
        case nil: "Enter the code from myce invite --app. Allow Local Network access when macOS asks."
        }
    }

    private func changeStorage() {
        chooseFolder(current: model.location) { parent in
            Task { await model.move(to: parent.appending(path: folder).path) }
        }
    }

    private func chooseFolder(current: String? = nil, apply: @escaping (URL) -> Void) {
        let panel = NSOpenPanel()
        panel.title = "Mycelium worker storage"
        panel.message = current.map { "Current location: \($0)" } ?? "Choose where to store fleet work, environments, and caches."
        panel.canChooseFiles = false
        panel.canChooseDirectories = true
        panel.canCreateDirectories = true
        panel.prompt = "Choose"
        NSApp.activate(ignoringOtherApps: true)
        if panel.runModal() == .OK, let url = panel.url { apply(url) }
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        // No Dock icon, even when run outside the app bundle.
        NSApp.setActivationPolicy(.accessory)
        // The app opens at login so the switch is there; the worker doesn't.
        // Register once; afterwards the owner's choice in System Settings stands.
        let key = "registeredLoginItem"
        #if DEBUG
        if ProcessInfo.processInfo.environment["MYCE_MENU_TEST_ROOT"] != nil { return }
        #endif
        if Bundle.main.bundleURL.pathExtension == "app", !UserDefaults.standard.bool(forKey: key),
           (try? SMAppService.mainApp.register()) != nil {
            UserDefaults.standard.set(true, forKey: key)
        }
    }
}
