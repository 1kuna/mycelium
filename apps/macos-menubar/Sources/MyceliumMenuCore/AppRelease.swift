import Foundation

/// A fleet version, `v7.0.YYYYMMDDHHMMSS-gCOMMIT`. The app carries the one it
/// was built with. Every version a fleet runs is a public release under the
/// same name, so the fleet's version says which update this Mac needs: the
/// newest release may be ahead of a fleet that hasn't taken it.
public struct AppRelease: Equatable, Sendable {
    public var name: String
    private var stamp: String

    public init?(_ name: String?) {
        guard let name, let match = name.wholeMatch(of: /v7\.0\.(\d{14})-g[0-9a-f]{9}/) else { return nil }
        self.name = name
        stamp = String(match.1)
    }

    public func isOlder(than other: AppRelease) -> Bool { stamp < other.stamp }

    public var feed: String { "https://github.com/1kuna/mycelium/releases/download/\(name)/appcast-macos.xml" }
}

/// What the app says about its own version.
public enum AppUpdate: Equatable, Sendable {
    /// Downloaded and verified; installing it takes one click.
    case ready(notes: [String])
    case installing
    /// The fleet runs a newer version than this app, and its download isn't here yet.
    case behind
    case failed(String)
}
