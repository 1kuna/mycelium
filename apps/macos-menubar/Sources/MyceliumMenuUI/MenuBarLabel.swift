import AppKit
import MyceliumMenuCore
import SwiftUI

/// The menu-bar item. Off is an empty ring. On fills it: a solid center while
/// ready, the share lent with its number while jobs run. A broken ring means
/// a change under way, an exclamation mark means the fleet can't use this Mac,
/// and a dot at the corner means an update is ready.
public struct MenuBarLabel: View {
    public var phase: Phase
    public var link: FleetLink
    public var jobs: Int
    public var share: Double
    public var updateReady: Bool

    public init(phase: Phase, link: FleetLink = .ready, jobs: Int = 0, share: Double = 0, updateReady: Bool = false) {
        self.phase = phase
        self.link = link
        self.jobs = jobs
        self.share = share
        self.updateReady = updateReady
    }

    enum Mark: Equatable { case empty, solid, changing, attention, share(Double) }

    var mark: Mark {
        switch phase {
        case .notSetUp, .off: return .empty
        case .starting, .stopping: return .changing
        case .lending:
            switch link {
            case .unreachable, .paused: return .attention
            case .connecting where jobs == 0: return .changing
            case .ready where jobs == 0: return .solid
            case .connecting, .ready: return .share(share)
            }
        }
    }

    public var body: some View {
        let words = Words.menuBar(phase, link: link, jobs: jobs, share: share, updateReady: updateReady)
        HStack(spacing: 4) {
            Image(nsImage: Self.image(mark, updateReady: updateReady))
            if case .share(let share) = mark {
                Text(Words.lent(share) + "%")
                    .monospacedDigit()
            }
        }
        .help(words)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(words)
    }

    /// A template image, so the menu bar tints it for light, dark and
    /// highlighted states.
    static func image(_ mark: Mark, updateReady: Bool = false) -> NSImage {
        let size = NSSize(width: updateReady ? 19 : 16, height: 16)
        let image = NSImage(size: size, flipped: false) { rect in
            let width: CGFloat = 2
            let circle = NSRect(x: 2.5, y: 2.5, width: 11, height: 11)
            let center = NSPoint(x: circle.midX, y: circle.midY)
            let ring = NSBezierPath(ovalIn: circle)
            ring.lineWidth = width
            NSColor.black.setStroke()
            NSColor.black.setFill()
            switch mark {
            case .empty:
                ring.stroke()
            case .solid:
                ring.stroke()
                NSBezierPath(ovalIn: circle.insetBy(dx: 2.75, dy: 2.75)).fill()
            case .changing:
                let part = CGFloat.pi * circle.width / 6
                ring.setLineDash([part * 0.6, part * 0.4], count: 2, phase: 0)
                ring.stroke()
            case .attention:
                ring.stroke()
                NSBezierPath(rect: NSRect(x: center.x - 0.75, y: center.y - 0.5, width: 1.5, height: 3.5)).fill()
                NSBezierPath(rect: NSRect(x: center.x - 0.75, y: center.y - 3, width: 1.5, height: 1.5)).fill()
            case .share(let share):
                NSColor.black.withAlphaComponent(0.3).setStroke()
                ring.stroke()
                let arc = NSBezierPath()
                // A job that uses almost nothing still shows as working.
                let shown = CGFloat(max(0.04, min(1, share)))
                arc.appendArc(withCenter: center, radius: circle.width / 2, startAngle: 90, endAngle: 90 - 360 * shown, clockwise: true)
                arc.lineWidth = width
                arc.lineCapStyle = .round
                NSColor.black.setStroke()
                arc.stroke()
            }
            if updateReady {
                let dot = NSRect(x: rect.maxX - 6, y: rect.maxY - 6, width: 6, height: 6)
                NSGraphicsContext.current?.compositingOperation = .clear
                NSBezierPath(ovalIn: dot.insetBy(dx: -1.5, dy: -1.5)).fill()
                NSGraphicsContext.current?.compositingOperation = .sourceOver
                NSBezierPath(ovalIn: dot).fill()
            }
            return true
        }
        image.isTemplate = true
        return image
    }
}
