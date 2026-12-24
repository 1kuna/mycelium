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
        try render(PopoverView(state: state, choose: { _ in }, quit: {}), dark: dark, name: name)
    }

    static func render(_ content: some View, dark: Bool, name: String) throws -> NSBitmapImageRep {
        let appearance = NSAppearance(named: dark ? .darkAqua : .aqua)
        let view = NSHostingView(rootView: content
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

    /// Off while a job saves offers a way to stop at once.
    @Test func stoppingOffersStopNow() throws {
        let stopping = try Self.render(PopoverState(phase: .stopping, laptop: true, busy: true), dark: false, name: "stopping")
        let off = try Self.render(.previewOff, dark: false, name: "off")
        #expect(stopping.size.height > off.size.height + 20)
        let saving = try Self.render(PopoverState(phase: .stopping, laptop: true, busy: true, jobs: PopoverState.previewLending.jobs,
                                                  now: PopoverState.previewLending.now), dark: false, name: "stopping-jobs")
        #expect(saving.size.height > stopping.size.height + 40)
    }

    /// A ready update offers its one button; the other states only inform.
    @Test(arguments: [false, true])
    func updating(dark: Bool) throws {
        var state = PopoverState.previewLending
        state.update = .ready(notes: ["Finish jobs before Off ends", "Show what each job uses"])
        let ready = try Self.render(state, dark: dark, name: "update-ready")
        var off = PopoverState.previewOff
        off.update = .behind
        let behind = try Self.render(off, dark: dark, name: "update-behind")
        off.update = .failed("The download is damaged.")
        let failed = try Self.render(off, dark: dark, name: "update-failed")
        #expect(ready.size.height > (try Self.render(.previewLending, dark: dark, name: "on")).size.height + 40)
        #expect(Self.greenPixels(behind) == 0 && Self.greenPixels(failed) == 0)
    }

    @Test(arguments: [false, true])
    func enrolling(dark: Bool) throws {
        let rep = try Self.render(EnrollmentView(code: .constant("K7QM-4XHT-9RWD"), folder: "~/Library/Application Support/Mycelium Worker Data",
                                                 fleetNearby: true, joining: nil, busy: false, error: nil, chooseFolder: {}, join: {}),
                                  dark: dark, name: "join")
        #expect(rep.size.width == PopoverView.width)
        // An app too old to join its fleet still offers the update.
        let old = try Self.render(EnrollmentView(code: .constant(""), folder: "~/Library/Application Support/Mycelium Worker Data",
                                                 fleetNearby: true, joining: nil, busy: false, error: nil, update: .ready(notes: []),
                                                 chooseFolder: {}, join: {}), dark: dark, name: "join-update")
        #expect(old.size.height > rep.size.height + 40)
    }

    /// Ready, working, and cut off from the fleet must not look alike.
    @Test func menuBarTellsStatesApart() throws {
        let labels = [
            MenuBarLabel(phase: .off), MenuBarLabel(phase: .starting), MenuBarLabel(phase: .lending),
            MenuBarLabel(phase: .lending, jobs: 1, share: 0.38), MenuBarLabel(phase: .lending, link: .unreachable, jobs: 1, share: 0.38),
        ]
        let images = labels.map { MenuBarLabel.image($0.mark) } + [MenuBarLabel.image(.solid, updateReady: true)]
        let templates = images.filter { $0.isTemplate }.count
        let distinct = Set(images.compactMap { $0.tiffRepresentation }).count
        #expect(templates == images.count && distinct == images.count)
    }

    @Test(arguments: [false, true])
    func onWithoutWork(dark: Bool) throws {
        for (name, link) in [("ready", FleetLink.ready), ("connecting", .connecting), ("paused", .paused), ("unreachable", .unreachable)] {
            let rep = try Self.render(PopoverState(phase: .lending, link: link, laptop: true), dark: dark, name: name)
            #expect(rep.size.height > 100)
        }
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
