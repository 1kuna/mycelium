import AppKit
import MyceliumMenuCore
import SwiftUI

/// Joins this Mac with the one line `myce invite` prints on a fleet machine.
/// The line carries a one-time ticket, so it's never shown, logged or saved:
/// it goes from the field to the shell's standard input and nowhere else.
struct JoinView: View {
    static let windowID = "join"

    @Environment(MenuModel.self) private var model
    @Environment(\.dismissWindow) private var dismissWindow
    @State private var line = ""
    @State private var phase: Phase = .ready

    enum Phase: Equatable {
        case ready
        case joining
        case joined
        case failed(String)
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            HStack(spacing: 12) {
                Badge(symbol: "point.3.connected.trianglepath.dotted", tint: .green, size: 40)
                VStack(alignment: .leading, spacing: 2) {
                    Text("Join This Mac")
                        .font(.system(size: 15, weight: .semibold))
                    Text("Lend it to your fleet whenever you're away.")
                        .font(.system(size: 12))
                        .foregroundStyle(.secondary)
                }
            }

            VStack(alignment: .leading, spacing: 8) {
                (Text("On any machine already in your fleet, run ")
                    + Text("myce invite").font(.system(size: 12, design: .monospaced))
                    + Text(", then paste the line it prints."))
                    .font(.system(size: 12))
                    .fixedSize(horizontal: false, vertical: true)
                SecureField("Invite line", text: $line)
                    .textFieldStyle(.roundedBorder)
                    .disabled(phase == .joining || phase == .joined)
                    .onSubmit(join)
                Text(hint)
                    .font(.system(size: 11))
                    .foregroundStyle(hintIsError ? AnyShapeStyle(.red) : AnyShapeStyle(.secondary))
                    .fixedSize(horizontal: false, vertical: true)
            }

            HStack {
                if phase == .joining {
                    ProgressView().controlSize(.small)
                    Text("Joining… this can take a minute.")
                        .font(.system(size: 12))
                        .foregroundStyle(.secondary)
                }
                Spacer()
                if phase == .joined {
                    Button("Done") { close() }
                        .keyboardShortcut(.defaultAction)
                } else {
                    Button("Cancel") { close() }
                        .keyboardShortcut(.cancelAction)
                        .disabled(phase == .joining)
                    Button("Join", action: join)
                        .keyboardShortcut(.defaultAction)
                        .disabled(!JoinLine.validate(line) || phase == .joining)
                }
            }
        }
        .padding(20)
        .frame(width: 440)
    }

    private var hint: String {
        switch phase {
        case .joined: return "This Mac joined your fleet. It lends while you're away and stops the moment you're back."
        case .failed(let message): return "Couldn't join: \(message)"
        default:
            if !line.isEmpty && !JoinLine.validate(line) {
                return "That isn't an invite line. Copy the whole line myce invite printed."
            }
            return "The line holds a one-time ticket that expires after 15 minutes. It isn't shown or saved."
        }
    }

    private var hintIsError: Bool {
        if case .failed = phase { return true }
        return !line.isEmpty && !JoinLine.validate(line)
    }

    private func join() {
        guard JoinLine.validate(line), phase != .joining else { return }
        let script = Data((line.trimmingCharacters(in: .whitespacesAndNewlines) + "\n").utf8)
        line = ""
        phase = .joining
        Task {
            let output = await MyceCLI.run(executable: URL(filePath: "/bin/sh"), arguments: ["-s"], stdin: script, timeout: .seconds(1200))
            phase = output.status == 0 ? .joined : .failed(output.message)
            await model.refresh()
        }
    }

    private func close() {
        line = ""
        phase = .ready
        dismissWindow(id: Self.windowID)
    }
}
