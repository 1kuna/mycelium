import AppKit
import MyceliumMenuCore
import SwiftUI

/// The menu-bar item: the Mycelium mark, with the share lent beside it while
/// lending. Off dims the mark; a change in progress half-dims it.
public struct MenuBarLabel: View {
    public var phase: Phase
    public var share: Double

    public init(phase: Phase, share: Double) {
        self.phase = phase
        self.share = share
    }

    public var body: some View {
        HStack(spacing: 4) {
            Image(nsImage: Self.icon(phase: phase))
            if phase == .lending {
                Text(Words.percent(share) + "%")
                    .monospacedDigit()
            }
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(phase == .lending ? "Mycelium: \(Words.percent(share))% lent" : "Mycelium: \(Words.headline(phase))")
    }

    /// assets/logo/mark.svg: in the app bundle's Resources, or in the source
    /// checkout this was built from.
    static let mark: NSImage = {
        let url = Bundle.main.url(forResource: "MenuBarMark", withExtension: "svg")
            ?? URL(filePath: #filePath).deletingLastPathComponent().appending(path: "../../../../assets/logo/mark.svg").standardized
        guard let image = NSImage(contentsOf: url) else { fatalError("Mycelium's menu-bar mark is missing at \(url.path)") }
        return image
    }()

    /// A template image, so the menu bar tints it for light, dark and
    /// highlighted states.
    static func icon(phase: Phase) -> NSImage {
        let size = NSSize(width: 18, height: 18)
        let image = NSImage(size: size, flipped: false) { rect in
            let alpha: CGFloat = switch phase {
            case .lending: 1
            case .starting, .stopping: 0.65
            default: 0.4
            }
            mark.draw(in: rect, from: .zero, operation: .sourceOver, fraction: alpha)
            return true
        }
        image.isTemplate = true
        return image
    }
}
