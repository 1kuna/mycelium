import AppKit
import SwiftUI

extension View {
    /// Keeps the hosting window exactly as tall as this view, top edge fixed.
    /// The menu-bar window grows with its content but doesn't shrink back on
    /// its own, which leaves a blank band after a job list empties.
    public func fitsWindowHeight() -> some View {
        modifier(FitWindowHeight())
    }
}

private struct FitWindowHeight: ViewModifier {
    @State private var window = WindowReference()
    @State private var height: CGFloat = 0

    func body(content: Content) -> some View {
        content
            .background {
                GeometryReader { proxy in
                    Color.clear
                        .onAppear { fit(proxy.size.height) }
                        .onChange(of: proxy.size.height) { _, h in fit(h) }
                }
                WindowFinder(reference: window) { fit(height) }
            }
    }

    private func fit(_ newHeight: CGFloat) {
        height = newHeight
        guard newHeight > 0, let window = window.window else { return }
        let content = window.contentRect(forFrameRect: window.frame)
        guard abs(content.height - newHeight) > 0.5 else { return }
        var frame = window.frame
        let delta = window.frameRect(forContentRect: NSRect(x: 0, y: 0, width: content.width, height: newHeight)).height - frame.height
        frame.origin.y -= delta
        frame.size.height += delta
        window.setFrame(frame, display: true)
    }
}

private final class WindowReference {
    weak var window: NSWindow?
}

private struct WindowFinder: NSViewRepresentable {
    var reference: WindowReference
    var found: () -> Void

    func makeNSView(context: Context) -> NSView {
        let view = NSView()
        DispatchQueue.main.async {
            reference.window = view.window
            found()
        }
        return view
    }

    func updateNSView(_ view: NSView, context: Context) {
        if reference.window !== view.window {
            reference.window = view.window
            DispatchQueue.main.async { found() }
        }
    }
}
