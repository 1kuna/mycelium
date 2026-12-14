import AppKit
import Foundation
import MyceliumMenuCore
@testable import MyceliumMenuUI
import SwiftUI
import Testing

/// Renders the popover in light and dark through AppKit, as the menu-bar
/// window draws it. Set MYCE_SCREENSHOTS to a folder to keep the PNGs.
@MainActor
@Suite("Popover snapshots")
struct PopoverSnapshotTests {
    static func render(_ state: PopoverState, dark: Bool, name: String) throws -> NSBitmapImageRep {
        let appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        let view = NSHostingView(rootView: PopoverView(state: state, choose: { _ in }, quit: {})
            .background(Color(nsColor: .windowBackgroundColor)))
        view.appearance = appearance
        view.frame = NSRect(origin: .zero, size: view.fittingSize)
        let window = NSWindow(contentRect: view.frame, styleMask: .borderless, backing: .buffered, defer: false)
        window.appearance = appearance
        window.contentView = view
        view.layoutSubtreeIfNeeded()
        let rep = try #require(view.bitmapImageRepForCachingDisplay(in: view.bounds))
        view.cacheDisplay(in: view.bounds, to: rep)
        if let folder = ProcessInfo.processInfo.environment["MYCE_SCREENSHOTS"] {
            let url = URL(filePath: folder).appending(path: "\(name)-\(dark ? "dark" : "light").png")
            try #require(rep.representation(using: .png, properties: [:])).write(to: url)
        }
        return rep
    }

    /// Pixels close to Mycelium green in either appearance.
    static func greenPixels(_ rep: NSBitmapImageRep) -> Int {
        var count = 0
        for x in stride(from: 0, to: rep.pixelsWide, by: 2) {
            for y in stride(from: 0, to: rep.pixelsHigh, by: 2) {
                guard let c = rep.colorAt(x: x, y: y)?.usingColorSpace(.sRGB) else { continue }
                if c.greenComponent - max(c.redComponent, c.blueComponent) > 0.2 { count += 1 }
            }
        }
        return count
    }

    static func brightness(_ rep: NSBitmapImageRep) -> CGFloat {
        rep.colorAt(x: 2, y: rep.pixelsHigh - 3)?.usingColorSpace(.sRGB)?.brightnessComponent ?? -1
    }

    @Test(arguments: [false, true])
    func lending(dark: Bool) throws {
        let rep = try Self.render(.previewLending, dark: dark, name: "on")
        let off = try Self.render(.previewOff, dark: dark, name: "off")
        #expect(rep.size.width == PopoverView.width)
        #expect(rep.size.height > off.size.height + 100) // Chart, usage and jobs.
        #expect(Self.greenPixels(rep) > 500) // The On segment and the history.
        #expect(Self.greenPixels(off) == 0)
        #expect(dark ? Self.brightness(rep) < 0.4 : Self.brightness(rep) > 0.8)
    }

    @Test func notSetUpHasNoControlInUse() throws {
        let rep = try Self.render(PopoverState(phase: .notSetUp, laptop: false), dark: false, name: "not-set-up")
        #expect(Self.greenPixels(rep) == 0)
    }

    /// The mark from assets/logo draws as a template, fainter while Off.
    @Test func menuBarMark() throws {
        func ink(_ phase: Phase) throws -> Int {
            let image = MenuBarLabel.icon(phase: phase)
            #expect(image.isTemplate && image.size == NSSize(width: 18, height: 18))
            let tiff = try #require(image.tiffRepresentation)
            let rep = try #require(NSBitmapImageRep(data: tiff))
            var sum = 0
            for x in 0..<rep.pixelsWide { for y in 0..<rep.pixelsHigh { sum += Int((rep.colorAt(x: x, y: y)?.alphaComponent ?? 0) * 255) } }
            return sum
        }
        let on = try ink(.lending), off = try ink(.off)
        #expect(on > 0 && off > 0 && off < on)
    }
}

@MainActor
@Suite("Join steps snapshot")
struct JoinStepsSnapshotTests {
    @Test(arguments: [false, true])
    func joining(dark: Bool) throws {
        var p = JoinProgress.mac
        let now = Date.now
        p.apply(StepEvent(step: "find", state: "done", detail: "https://queue.example:7332"), at: now.addingTimeInterval(-5))
        p.apply(StepEvent(step: "verify", state: "done"), at: now.addingTimeInterval(-4))
        p.apply(StepEvent(step: "install", state: "failed", detail: "the worker data folder is not empty"), at: now)
        let appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        let view = NSHostingView(rootView: JoinStepsView(progress: p).padding(16).frame(width: PopoverView.width)
            .background(Color(nsColor: .windowBackgroundColor)))
        view.appearance = appearance
        view.frame = NSRect(origin: .zero, size: view.fittingSize)
        view.layoutSubtreeIfNeeded()
        let rep = try #require(view.bitmapImageRepForCachingDisplay(in: view.bounds))
        view.cacheDisplay(in: view.bounds, to: rep)
        if let folder = ProcessInfo.processInfo.environment["MYCE_SCREENSHOTS"] {
            try #require(rep.representation(using: .png, properties: [:]))
                .write(to: URL(filePath: folder).appending(path: "join-steps-\(dark ? "dark" : "light").png"))
        }
        #expect(rep.size.height > 100) // Four rows and a failure message.
        #expect(PopoverSnapshotTests.greenPixels(rep) > 20) // Two finished steps.
    }
}
