import MyceliumMenuCore
import SwiftUI

/// Joining: one code, then the steps as they happen.
public struct EnrollmentView: View {
    @Binding var code: String
    var folder: String
    var fleetNearby: Bool?
    var joining: JoinProgress?
    var busy: Bool
    var error: String?
    var update: AppUpdate?
    var installUpdate: () -> Void
    var chooseFolder: () -> Void
    var join: () -> Void

    public init(code: Binding<String>, folder: String, fleetNearby: Bool?, joining: JoinProgress?, busy: Bool,
                error: String?, update: AppUpdate? = nil, installUpdate: @escaping () -> Void = {},
                chooseFolder: @escaping () -> Void, join: @escaping () -> Void) {
        _code = code
        self.folder = folder
        self.fleetNearby = fleetNearby
        self.joining = joining
        self.busy = busy
        self.error = error
        self.update = update
        self.installUpdate = installUpdate
        self.chooseFolder = chooseFolder
        self.join = join
    }

    public var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Join your fleet").font(.headline)
            if joining?.claimed != true {
                Text(Words.nearby(fleetNearby))
                    .font(.subheadline)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
                TextField("XXXX-XXXX-XXXX", text: $code)
                    .font(.system(size: 15, design: .monospaced))
                    .accessibilityLabel("Join code")
                    .disabled(busy)
                HStack(alignment: .firstTextBaseline) {
                    Text("Files go in \(folder)")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                        .lineLimit(2)
                    Spacer()
                    Button("Change…", action: chooseFolder)
                        .controlSize(.small)
                        .disabled(busy)
                }
            }
            if let joining {
                JoinStepsView(progress: joining)
                    .padding(.vertical, 4)
            } else if let error {
                Text(error).font(.caption).foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
            }
            Button(busy ? "Joining…" : joining?.failed == true ? "Try again" : "Join", action: join)
                .keyboardShortcut(.defaultAction)
                .disabled(busy || joining?.claimed != true && code.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
            Text("Nothing runs on this Mac until you switch it On.")
                .font(.caption)
                .foregroundStyle(.secondary)
            // An app too old for its fleet can't join, so the way out is here too.
            if let update {
                Rule()
                UpdateRow(update: update, enabled: !busy, install: installUpdate)
            }
        }
        .padding(16)
        .frame(width: PopoverView.width)
    }
}
