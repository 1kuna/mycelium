import MyceliumMenuCore
import SwiftUI

/// One glyph and tint per state, shared by the menu-bar icon and the menu.
struct StateStyle {
    var symbol: String
    var tint: Color
    /// Shown beside the menu-bar glyph: the number of jobs that matter now.
    var count: Int?

    init(_ state: LendingState) {
        switch state {
        case .lending(let n):
            // Connected nodes: the fleet. Filled while work runs here.
            symbol = n > 0 ? "point.3.filled.connected.trianglepath.dotted" : "point.3.connected.trianglepath.dotted"
            tint = .green
            count = n > 0 ? n : nil
        case .yours(let n):
            symbol = n > 0 ? "snowflake" : "person.fill"
            tint = .blue
            count = n > 0 ? n : nil
        case .notNow:
            symbol = "moon.zzz.fill"
            tint = .indigo
            count = nil
        case .resting(.battery):
            symbol = "powerplug.fill"
            tint = .orange
            count = nil
        case .resting(.heat):
            symbol = "thermometer.medium"
            tint = .orange
            count = nil
        case .resting(.memory):
            symbol = "memorychip"
            tint = .orange
            count = nil
        case .resting:
            symbol = "hourglass"
            tint = .orange
            count = nil
        case .heldByFleet:
            symbol = "pause.fill"
            tint = .gray
            count = nil
        case .offline:
            symbol = "network.slash"
            tint = .red
            count = nil
        case .notJoined:
            symbol = "circle.dashed"
            tint = .gray
            count = nil
        case .checking:
            symbol = "point.3.connected.trianglepath.dotted"
            tint = .gray
            count = nil
        }
    }

    static func job(_ phase: JobPhase) -> (symbol: String, tint: Color) {
        switch phase {
        case .running: ("play.fill", .green)
        case .frozen: ("snowflake", .cyan)
        case .moving: ("arrow.right", .orange)
        }
    }
}

/// A Control Center–style round badge: white glyph on a tinted circle.
struct Badge: View {
    var symbol: String
    var tint: Color
    var size: CGFloat = 26

    var body: some View {
        Circle()
            .fill(tint.gradient)
            .frame(width: size, height: size)
            .overlay {
                Image(systemName: symbol)
                    .font(.system(size: size * 0.44, weight: .semibold))
                    .foregroundStyle(.white)
                    .contentTransition(.symbolEffect(.replace))
            }
            .accessibilityHidden(true)
    }
}
