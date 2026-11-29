import AppKit
import MyceliumMenuCore
import SwiftUI

/// The menu: state in one sentence, this Mac's jobs, one switch, and a few
/// plain actions. Laid out like the system's own Wi-Fi and Bluetooth menus.
struct MenuContent: View {
    @Environment(MenuModel.self) private var model
    @Environment(\.openWindow) private var openWindow
    @Environment(\.dismiss) private var dismiss

    private static let maxJobs = 6

    var body: some View {
        let summary = model.summary
        VStack(alignment: .leading, spacing: 0) {
            header(summary)
                .padding(.horizontal, 14)
                .padding(.top, 12)
            Text(summary.sentence)
                .font(.system(size: 12))
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
                .padding(.horizontal, 14)
                .padding(.top, 8)
                .padding(.bottom, 10)
                .accessibilityIdentifier("sentence")

            if !summary.jobs.isEmpty {
                MenuDivider()
                SectionTitle(text: "On This Mac")
                ForEach(summary.jobs.prefix(Self.maxJobs)) { job in
                    JobRow(job: job)
                }
                if summary.jobs.count > Self.maxJobs {
                    Text("and \(summary.jobs.count - Self.maxJobs) more")
                        .font(.system(size: 11))
                        .foregroundStyle(.secondary)
                        .padding(.horizontal, 14)
                        .padding(.vertical, 4)
                }
                Spacer().frame(height: 6)
            }

            if let note = footnote(summary) {
                Text(note)
                    .font(.system(size: 11))
                    .foregroundStyle(model.actionError == nil ? AnyShapeStyle(.secondary) : AnyShapeStyle(.red))
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.horizontal, 14)
                    .padding(.bottom, 8)
            }

            MenuDivider()
            VStack(spacing: 0) {
                if summary.canJoin {
                    MenuRow(title: "Join This Mac…") {
                        dismiss()
                        NSApp.activate()
                        openWindow(id: JoinView.windowID)
                    }
                }
                if let page = summary.statusPage {
                    MenuRow(title: "Open Status Page") {
                        dismiss()
                        NSWorkspace.shared.open(page)
                    }
                }
                MenuRow(title: "Open at Login", checked: model.opensAtLogin) {
                    model.setOpensAtLogin(!model.opensAtLogin)
                }
            }
            .padding(.horizontal, 5)
            MenuDivider()
            MenuRow(title: "Quit Mycelium", shortcut: "⌘Q") { NSApp.terminate(nil) }
                .keyboardShortcut("q")
                .padding(.horizontal, 5)
                .padding(.bottom, 5)
        }
        .frame(width: 300)
        .fixedSize(horizontal: false, vertical: true)
        .fitsWindowHeight()
        .animation(.smooth(duration: 0.18), value: summary)
        .onAppear { model.menuOpen = true }
        .onDisappear { model.menuOpen = false }
    }

    @ViewBuilder
    private func header(_ summary: LendingSummary) -> some View {
        let style = StateStyle(summary.state)
        HStack(spacing: 10) {
            Badge(symbol: style.symbol, tint: style.tint)
            VStack(alignment: .leading, spacing: 1) {
                Text("Mycelium")
                    .font(.system(size: 13, weight: .semibold))
                Text(summary.title)
                    .font(.system(size: 11))
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText())
            }
            .accessibilityElement(children: .combine)
            Spacer(minLength: 8)
            if summary.toggle != nil || model.busy {
                Toggle(isOn: Binding(
                    get: { summary.toggle == .notNow },
                    set: { model.setLending($0) }
                )) {
                    Text(summary.toggle == .notNow ? "Not now" : "Lend again")
                }
                .toggleStyle(.switch)
                .controlSize(.small)
                .labelsHidden()
                .disabled(model.busy)
                .help(summary.toggle == .notNow ? "Not now: stop taking new work" : "Lend again")
                .accessibilityLabel(summary.toggle == .notNow ? "Lending. Turn off for Not now" : "Not now. Turn on to lend again")
            }
        }
    }

    private func footnote(_ summary: LendingSummary) -> String? {
        if let error = model.actionError { return error }
        switch summary.state {
        case .heldByFleet(.some): return "It lends again when the fleet resumes it."
        case .offline(.queueUnreachable(let detail)): return detail
        default: return nil
        }
    }
}

private struct JobRow: View {
    var job: LentJob

    var body: some View {
        let style = StateStyle.job(job.phase)
        HStack(spacing: 10) {
            Badge(symbol: style.symbol, tint: style.tint)
            VStack(alignment: .leading, spacing: 1) {
                Text(job.name)
                    .font(.system(size: 13))
                    .lineLimit(1)
                    .truncationMode(.middle)
                Text(job.project.isEmpty ? Words.phase(job.phase) : "\(job.project) · \(Words.phase(job.phase))")
                    .font(.system(size: 11))
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
            }
            Spacer(minLength: 8)
            if let since = job.since {
                TimelineView(.periodic(from: .now, by: 1)) { context in
                    Text(Words.elapsed(context.date.timeIntervalSince(since)))
                        .font(.system(size: 11))
                        .monospacedDigit()
                        .foregroundStyle(.secondary)
                }
            }
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 4)
        .accessibilityElement(children: .combine)
    }
}

private struct SectionTitle: View {
    var text: String
    var body: some View {
        Text(text)
            .font(.system(size: 11, weight: .semibold))
            .foregroundStyle(.secondary)
            .padding(.horizontal, 14)
            .padding(.top, 8)
            .padding(.bottom, 4)
            .accessibilityAddTraits(.isHeader)
    }
}

private struct MenuDivider: View {
    var body: some View {
        Divider().padding(.horizontal, 14).padding(.vertical, 5)
    }
}

/// A menu item: full-width hit target with the system's rounded hover fill.
private struct MenuRow: View {
    var title: String
    var checked: Bool? = nil
    var shortcut: String? = nil
    var action: () -> Void
    @State private var hovering = false

    var body: some View {
        Button(action: action) {
            HStack(spacing: 6) {
                Text(title)
                    .font(.system(size: 13))
                Spacer(minLength: 8)
                if checked == true {
                    Image(systemName: "checkmark")
                        .font(.system(size: 11, weight: .semibold))
                        .foregroundStyle(.secondary)
                }
                if let shortcut {
                    Text(shortcut)
                        .font(.system(size: 13))
                        .foregroundStyle(.tertiary)
                }
            }
            .padding(.horizontal, 9)
            .frame(height: 24)
            .contentShape(Rectangle())
            .background(
                RoundedRectangle(cornerRadius: 5, style: .continuous)
                    .fill(hovering ? Color.primary.opacity(0.1) : .clear)
            )
        }
        .buttonStyle(.plain)
        .onHover { hovering = $0 }
        .accessibilityAddTraits(checked == true ? .isSelected : [])
    }
}
