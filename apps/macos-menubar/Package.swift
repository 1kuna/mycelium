// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "MyceliumMenuBar",
    platforms: [.macOS(.v14)],
    products: [
        .executable(name: "MyceliumMenuBar", targets: ["MyceliumMenuBar"]),
    ],
    targets: [
        // Pure state model and `myce` CLI access: no UI, fully unit-tested.
        .target(name: "MyceliumMenuCore"),
        .executableTarget(name: "MyceliumMenuBar", dependencies: ["MyceliumMenuCore"]),
        .testTarget(
            name: "MyceliumMenuCoreTests",
            dependencies: ["MyceliumMenuCore"],
            resources: [.copy("Fixtures")]
        ),
    ]
)
