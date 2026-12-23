// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "MyceliumMenuBar",
    platforms: [.macOS(.v14)],
    products: [
        .executable(name: "MyceliumMenuBar", targets: ["MyceliumMenuBar"]),
    ],
    dependencies: [
        .package(url: "https://github.com/sparkle-project/Sparkle", exact: "2.10.1"),
    ],
    targets: [
        // `myce` and launchd access, OS usage counters and the pure state
        // they map to. No UI.
        .target(name: "MyceliumMenuCore"),
        // The menu-bar ring and the popover, renderable from plain values.
        .target(name: "MyceliumMenuUI", dependencies: ["MyceliumMenuCore"]),
        .executableTarget(name: "MyceliumMenuBar", dependencies: [
            "MyceliumMenuCore", "MyceliumMenuUI", .product(name: "Sparkle", package: "Sparkle"),
        ]),
        .testTarget(
            name: "MyceliumMenuTests",
            dependencies: ["MyceliumMenuCore", "MyceliumMenuUI"],
            resources: [.copy("Fixtures")]
        ),
    ]
)
