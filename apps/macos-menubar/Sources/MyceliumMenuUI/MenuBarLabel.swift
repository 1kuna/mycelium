import AppKit
import MyceliumMenuCore
import SwiftUI

/// The menu-bar item: a small ring filled to the share lent, with the number
/// beside it while lending. Off is an empty ring; a change in progress puts a
/// dot in the middle.
public struct MenuBarLabel: View {
    public var phase: Phase
    public var share: Double?

    public init(phase: Phase, share: Double?) {
        self.phase = phase
        self.share = share
    }

    public var body: some View {
        HStack(spacing: 4) {
            Image(nsImage: Self.ring(phase: phase, share: share ?? 0))
            if phase == .lending {
                Text(share.map { Words.percent($0) + "%" } ?? "—")
                    .monospacedDigit()
            }
        }
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(phase == .lending ? lendingLabel : "Mycelium: \(Words.headline(phase))")
    }

    private var lendingLabel: String {
        share.map { "Mycelium: \(Words.percent($0))% lent" } ?? "Mycelium: usage unavailable"
    }

    /// A template image, so the menu bar tints it for light, dark and
    /// highlighted states.
    static func ring(phase: Phase, share: Double) -> NSImage {
        let size = NSSize(width: 16, height: 16)
        let image = NSImage(size: size, flipped: false) { rect in
            let width: CGFloat = 2
            let circle = rect.insetBy(dx: 1.5 + width / 2, dy: 1.5 + width / 2)
            let center = NSPoint(x: circle.midX, y: circle.midY)
            let radius = circle.width / 2
            let track = NSBezierPath(ovalIn: circle)
            track.lineWidth = width
            NSColor.black.withAlphaComponent(phase == .lending ? 0.3 : 1).setStroke()
            track.stroke()
            switch phase {
            case .lending where share > 0:
                let arc = NSBezierPath()
                arc.appendArc(withCenter: center, radius: radius, startAngle: 90, endAngle: 90 - 360 * CGFloat(min(1, share)), clockwise: true)
                arc.lineWidth = width
                arc.lineCapStyle = .round
                NSColor.black.setStroke()
                arc.stroke()
            case .starting, .stopping:
                NSColor.black.setFill()
                NSBezierPath(ovalIn: NSRect(x: center.x - 2.5, y: center.y - 2.5, width: 5, height: 5)).fill()
            default:
                break
            }
            return true
        }
        image.isTemplate = true
        return image
    }
}
