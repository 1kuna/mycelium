import AppKit
import MyceliumMenuCore
import SwiftUI

/// Everything the popover shows, as a plain value.
public struct PopoverState: Equatable, Sendable {
    public var phase: Phase
    /// Counts while On.
    public var link: FleetLink
    public var laptop: Bool
    /// The control is waiting for the last choice to take effect.
    public var busy: Bool
    /// Stop now was pressed.
    public var stoppingNow: Bool
    public var usage: Usage
    public var history: ShareHistory
    public var jobs: [LocalJob]
    public var now: Date
    public var statusPage: URL?
    public var error: String?
    public var update: AppUpdate?
    /// A join or a storage move is under way.
    public var settingUp: Bool

    public init(phase: Phase, link: FleetLink = .ready, laptop: Bool, busy: Bool = false, stoppingNow: Bool = false, usage: Usage = .zero, history: ShareHistory = .init(),
                jobs: [LocalJob] = [], now: Date = .now, statusPage: URL? = nil, error: String? = nil,
                update: AppUpdate? = nil, settingUp: Bool = false) {
        self.phase = phase
        self.link = link
        self.laptop = laptop
        self.busy = busy
        self.stoppingNow = stoppingNow
        self.usage = usage
        self.history = history
        self.jobs = jobs
        self.now = now
        self.statusPage = statusPage
        self.error = error
        self.update = update
        self.settingUp = settingUp
    }
}

/// Direction C, "One Glance": the control, one big figure with an hour of
/// history, then CPU, GPU and memory, the jobs here, and a quiet footer.
public struct PopoverView: View {
    public var state: PopoverState
    public var choose: (LendMode) -> Void
    public var quit: () -> Void
    public var stopNow: () -> Void
    public var changeStorage: (() -> Void)?
    public var installUpdate: () -> Void

    @Environment(\.openURL) private var openURL

    public init(state: PopoverState, choose: @escaping (LendMode) -> Void, quit: @escaping () -> Void,
                stopNow: @escaping () -> Void = {},
                changeStorage: (() -> Void)? = nil,
                installUpdate: @escaping () -> Void = {}) {
        self.state = state
        self.choose = choose
        self.quit = quit
        self.stopNow = stopNow
        self.changeStorage = changeStorage
        self.installUpdate = installUpdate
    }

    public static let width: CGFloat = 300
    private static let maxJobs = 5

    public var body: some View {
        VStack(alignment: .leading, spacing: 0) {
            ModeControl(choices: LendMode.choices(laptop: state.laptop), selected: state.phase.mode, enabled: state.phase != .notSetUp && !state.busy, choose: choose)
                .padding(.bottom, 14)

            figure
            if let error = state.error {
                Text(error)
                    .font(.system(size: 11))
                    .foregroundStyle(.red)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.top, 6)
            }

            if state.phase == .stopping {
                Button(state.stoppingNow ? "Stopping…" : "Stop now", action: stopNow)
                    .disabled(state.stoppingNow)
                    .help("Jobs restart elsewhere from their last save.")
                    .padding(.top, 10)
            }

            if state.phase == .lending {
                // An hour without work has no story to draw.
                if state.history.points.contains(where: { $0.share >= 0.01 }) {
                    HistoryChart(history: state.history, now: state.now)
                        .padding(.top, 14)
                }
                if !state.jobs.isEmpty {
                    Rule()
                    UsageRow(usage: state.usage)
                }
            }
            if !state.jobs.isEmpty, state.phase == .lending || state.phase == .stopping {
                Rule()
                JobList(jobs: Array(state.jobs.prefix(Self.maxJobs)), more: max(0, state.jobs.count - Self.maxJobs), now: state.now)
            }

            if let update = state.update {
                Rule()
                UpdateRow(update: update, working: state.phase == .lending && !state.jobs.isEmpty, enabled: !state.settingUp, install: installUpdate)
            }

            Rule()
            HStack {
                if let page = state.statusPage {
                    FooterButton(title: "Status page") { openURL(page) }
                }
                if let changeStorage, state.phase == .off && !state.busy {
                    FooterButton(title: "Storage", action: changeStorage)
                }
                Spacer()
                FooterButton(title: Words.quit(state.phase), action: quit)
            }
        }
        .padding(16)
        .frame(width: Self.width)
    }

    @ViewBuilder private var figure: some View {
        let jobs = state.jobs.count
        if state.phase == .lending, let word = Words.headline(state.link, jobs: jobs) {
            let trouble = state.link == .unreachable || state.link == .paused
            Text(word)
                .font(.system(size: 40, weight: .bold))
                .foregroundStyle(trouble ? AnyShapeStyle(.orange) : state.link == .ready ? AnyShapeStyle(.primary) : AnyShapeStyle(.tertiary))
            Text(Words.sentence(state.link, jobs: jobs))
                .font(.system(size: 13))
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
        } else if state.phase == .lending {
            HStack(alignment: .firstTextBaseline, spacing: 1) {
                Text(Words.lent(state.usage.share))
                    .font(.system(size: 46, weight: .bold))
                    .monospacedDigit()
                Text("%")
                    .font(.system(size: 20, weight: .semibold))
                    .foregroundStyle(.secondary)
            }
            .accessibilityElement(children: .combine)
            Text(Words.sentence(state.link, jobs: jobs))
                .font(.system(size: 13))
                .foregroundStyle(.secondary)
        } else {
            Text(Words.headline(state.phase))
                .font(.system(size: 46, weight: .bold))
                .foregroundStyle(.tertiary)
            Text(Words.sentence(state.phase))
                .font(.system(size: 13))
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
        }
    }
}

/// Off · Lid closed · On, styled like the system's segmented control, with On
/// in Mycelium green.
struct ModeControl: View {
    var choices: [LendMode]
    var selected: LendMode
    var enabled: Bool
    var choose: (LendMode) -> Void

    var body: some View {
        HStack(spacing: 2) {
            ForEach(choices, id: \.self) { mode in
                let isSelected = mode == selected
                Button { if !isSelected { choose(mode) } } label: {
                    Text(mode.title)
                        .font(.system(size: 12, weight: isSelected ? .semibold : .regular))
                        .foregroundStyle(isSelected && mode == .on ? AnyShapeStyle(.white) : isSelected ? AnyShapeStyle(.primary) : AnyShapeStyle(.secondary))
                        .frame(maxWidth: .infinity)
                        .frame(height: 24)
                        .background {
                            if isSelected {
                                RoundedRectangle(cornerRadius: 6, style: .continuous)
                                    .fill(mode == .on ? AnyShapeStyle(Palette.green) : AnyShapeStyle(Palette.raised))
                                    .shadow(color: .black.opacity(0.12), radius: 1, y: 0.5)
                            }
                        }
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .disabled(!enabled || !mode.available)
                .opacity(mode.available ? 1 : 0.45)
                .help(mode.available ? "" : "Not available yet: macOS sleeps when the lid closes.")
                .accessibilityAddTraits(isSelected ? .isSelected : [])
            }
        }
        .padding(2)
        .background(RoundedRectangle(cornerRadius: 8, style: .continuous).fill(Palette.track))
        .opacity(enabled ? 1 : 0.7)
    }
}

/// The lent share over the last hour, oldest on the left.
struct HistoryChart: View {
    var history: ShareHistory
    var now: Date

    var body: some View {
        VStack(spacing: 4) {
            GeometryReader { proxy in
                ZStack(alignment: .bottom) {
                    Rectangle().fill(Palette.track).frame(height: 2)
                    ShareArea(points: history.points, now: now)
                        .fill(Palette.green)
                }
                .frame(width: proxy.size.width, height: proxy.size.height, alignment: .bottom)
            }
            .frame(height: 56)
            HStack {
                Text("1 hour ago")
                Spacer()
                Text("now")
            }
            .font(.system(size: 10))
            .foregroundStyle(.tertiary)
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel("Share lent over the last hour")
    }
}

/// A step area: each sample holds until the next one.
struct ShareArea: Shape {
    var points: [ShareHistory.Point]
    var now: Date

    func path(in rect: CGRect) -> Path {
        var path = Path()
        guard let first = points.first else { return path }
        let start = now.addingTimeInterval(-ShareHistory.window)
        func x(_ date: Date) -> CGFloat {
            rect.minX + rect.width * CGFloat(max(0, min(1, date.timeIntervalSince(start) / ShareHistory.window)))
        }
        func y(_ share: Double) -> CGFloat { rect.maxY - rect.height * CGFloat(max(0, min(1, share))) }
        path.move(to: CGPoint(x: x(first.at), y: rect.maxY))
        var last = first
        for point in points {
            path.addLine(to: CGPoint(x: x(point.at), y: y(last.share)))
            path.addLine(to: CGPoint(x: x(point.at), y: y(point.share)))
            last = point
        }
        path.addLine(to: CGPoint(x: x(now), y: y(last.share)))
        path.addLine(to: CGPoint(x: x(now), y: rect.maxY))
        path.closeSubpath()
        return path
    }
}

struct UsageRow: View {
    var usage: Usage

    var body: some View {
        HStack {
            figure("CPU", Words.cores(usage.cpuCores), "/\(usage.totalCores)")
            Spacer()
            figure("GPU", Words.percent(usage.gpu), "%")
            Spacer()
            figure("Memory", Words.gigabytes(usage.memoryBytes), "/\(Words.gigabytes(usage.totalMemoryBytes)) GB")
        }
        .font(.system(size: 12))
    }

    private func figure(_ label: String, _ value: String, _ unit: String) -> some View {
        (Text(label + " ").foregroundStyle(.secondary)
            + Text(value).fontWeight(.semibold).foregroundStyle(.primary)
            + Text(unit).foregroundStyle(.secondary))
            .monospacedDigit()
    }
}

/// A's short job list: name, project and how long it has run here.
struct JobList: View {
    var jobs: [LocalJob]
    var more: Int
    var now: Date

    var body: some View {
        VStack(alignment: .leading, spacing: 7) {
            ForEach(jobs) { job in
                HStack(spacing: 10) {
                    Text(job.name)
                        .font(.system(size: 13, weight: .semibold))
                        .lineLimit(1)
                        .truncationMode(.middle)
                    Spacer(minLength: 4)
                    Text(job.project)
                        .lineLimit(1)
                        .foregroundStyle(.secondary)
                    if let since = job.since {
                        Text(Words.elapsed(now.timeIntervalSince(since)))
                            .monospacedDigit()
                            .foregroundStyle(.secondary)
                            .frame(minWidth: 44, alignment: .trailing)
                    }
                }
                .font(.system(size: 12))
            }
            if more > 0 {
                Text("and \(more) more")
                    .font(.system(size: 11))
                    .foregroundStyle(.secondary)
            }
        }
    }
}

/// A new version, waiting for one click.
struct UpdateRow: View {
    var update: AppUpdate
    /// Jobs run here now.
    var working = false
    /// Installing closes the app, which would cut off a join or a storage move.
    var enabled: Bool
    var install: () -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 3) {
            HStack(alignment: .firstTextBaseline) {
                Text(Words.updateTitle(update))
                    .font(.system(size: 13, weight: .semibold))
                Spacer(minLength: 0)
                if case .ready = update {
                    Button("Update", action: install)
                        .buttonStyle(.borderedProminent)
                        .tint(Palette.green)
                        .controlSize(.small)
                        .disabled(!enabled)
                }
            }
            ForEach(Words.updateLines(update, working: working), id: \.self) { line in
                Text(line)
                    .font(.system(size: 11))
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
    }
}

struct FooterButton: View {
    var title: String
    var action: () -> Void

    var body: some View {
        Button(action: action) {
            Text(title)
                .font(.system(size: 12))
                .foregroundStyle(.secondary)
                .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }
}

struct Rule: View {
    var body: some View {
        Rectangle()
            .fill(Palette.track)
            .frame(height: 1)
            .padding(.vertical, 12)
    }
}

enum Palette {
    static let green = Color(nsColor: NSColor(name: nil) { appearance in
        appearance.bestMatch(from: [.darkAqua, .aqua]) == .darkAqua
            ? NSColor(srgbRed: 0.19, green: 0.78, blue: 0.43, alpha: 1)
            : NSColor(srgbRed: 0.13, green: 0.62, blue: 0.33, alpha: 1)
    })
    static let track = Color(nsColor: NSColor(name: nil) { appearance in
        appearance.bestMatch(from: [.darkAqua, .aqua]) == .darkAqua
            ? NSColor(white: 1, alpha: 0.1)
            : NSColor(white: 0, alpha: 0.07)
    })
    static let raised = Color(nsColor: NSColor(name: nil) { appearance in
        appearance.bestMatch(from: [.darkAqua, .aqua]) == .darkAqua
            ? NSColor(white: 1, alpha: 0.2)
            : NSColor.white
    })
}

#Preview("On, light") {
    PopoverView(state: .previewLending, choose: { _ in }, quit: {})
        .preferredColorScheme(.light)
}

#Preview("On, dark") {
    PopoverView(state: .previewLending, choose: { _ in }, quit: {})
        .preferredColorScheme(.dark)
}

#Preview("Off, light") {
    PopoverView(state: .previewOff, choose: { _ in }, quit: {})
        .preferredColorScheme(.light)
}

#Preview("Off, dark") {
    PopoverView(state: .previewOff, choose: { _ in }, quit: {})
        .preferredColorScheme(.dark)
}

extension PopoverState {
    /// A MacBook lending for about forty minutes, with two jobs.
    public static var previewLending: PopoverState {
        let now = Date(timeIntervalSince1970: 1_796_330_000)
        var history = ShareHistory()
        for step in 0...720 {
            let minutes = Double(step) / 12
            let ramp = minutes < 22 ? 0.02 : min(0.38, 0.18 + (minutes - 22) * 0.012)
            history.append(ramp + 0.01 * sin(Double(step) / 11), at: now.addingTimeInterval(-3600 + Double(step) * 5))
        }
        let gb: UInt64 = 1 << 30
        return PopoverState(
            phase: .lending, laptop: true,
            usage: Usage(cpuCores: 5.2, totalCores: 16, gpu: 0.38, memoryBytes: 21 * gb, totalMemoryBytes: 64 * gb),
            history: history,
            jobs: [
                LocalJob(id: "a", name: "embed-corpus", project: "search", since: now.addingTimeInterval(-18 * 60)),
                LocalJob(id: "b", name: "pytorch-script", project: "vision-lab", since: now.addingTimeInterval(-6 * 60)),
            ],
            now: now,
            statusPage: URL(string: "http://queue.example:7331/"))
    }

    public static var previewOff: PopoverState {
        PopoverState(phase: .off, laptop: true, statusPage: URL(string: "http://queue.example:7331/"))
    }
}
