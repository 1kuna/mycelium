import MyceliumMenuCore
import SwiftUI

/// The join's steps: each with its state, what it is doing, measured
/// progress when there is some, and elapsed time.
public struct JoinStepsView: View {
    public var progress: JoinProgress

    public init(progress: JoinProgress) {
        self.progress = progress
    }

    public var body: some View {
        TimelineView(.periodic(from: .now, by: 1)) { context in
            VStack(alignment: .leading, spacing: 8) {
                ForEach(progress.steps) { step in
                    row(step, now: context.date)
                }
            }
        }
    }

    private func row(_ step: JoinStep, now: Date) -> some View {
        HStack(alignment: .firstTextBaseline, spacing: 8) {
            icon(step.state)
                .frame(width: 14)
                .accessibilityLabel(Text(step.state.rawValue))
            VStack(alignment: .leading, spacing: 3) {
                Text(step.title)
                    .font(.system(size: 12))
                    .foregroundStyle(step.state == .waiting ? .secondary : .primary)
                if !step.detail.isEmpty {
                    Text(step.detail)
                        .font(.system(size: 11))
                        .foregroundStyle(step.state == .failed ? .red : .secondary)
                        .fixedSize(horizontal: false, vertical: true)
                        .textSelection(.enabled)
                }
                if step.state == .running {
                    if let fraction = step.fraction {
                        ProgressView(value: fraction).controlSize(.small)
                    } else {
                        ProgressView().progressViewStyle(.linear).controlSize(.small)
                    }
                }
            }
            Spacer(minLength: 4)
            if let elapsed = step.elapsed(at: now) {
                Text(Duration.seconds(elapsed.rounded()).formatted(.time(pattern: .minuteSecond)))
                    .font(.system(size: 11))
                    .monospacedDigit()
                    .foregroundStyle(.secondary)
            }
        }
        .accessibilityElement(children: .combine)
    }

    @ViewBuilder private func icon(_ state: JoinStep.State) -> some View {
        switch state {
        case .done: Image(systemName: "checkmark.circle.fill").foregroundStyle(.green)
        case .failed: Image(systemName: "exclamationmark.circle.fill").foregroundStyle(.red)
        case .running: Image(systemName: "circle.dotted").foregroundStyle(.tint)
        case .waiting: Image(systemName: "circle").foregroundStyle(.tertiary)
        }
    }
}
