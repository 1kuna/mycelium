// guest-vm KERNEL INITRD DISK SOCK MEMORY_MIB CPUS CMDLINE
// Runs one small Linux guest. The guest's connections to host port 6000 go to SOCK_6000.
// Ends when the guest does, or when standard input closes.
import Foundation
import Virtualization

setbuf(stdout, nil)
signal(SIGPIPE, SIG_IGN)
signal(SIGTERM, SIG_IGN)  // a stop is for the command's save, not for the machine under it
let a = CommandLine.arguments
func fail(_ s: String) -> Never { print("guest-vm: \(s)"); exit(1) }
guard a.count == 8, let memory = UInt64(a[5]), let cpus = Int(a[6]) else { fail("wrong arguments") }

let cfg = VZVirtualMachineConfiguration()
let boot = VZLinuxBootLoader(kernelURL: URL(fileURLWithPath: a[1]))
boot.initialRamdiskURL = URL(fileURLWithPath: a[2])
boot.commandLine = a[7]
cfg.bootLoader = boot
cfg.memorySize = min(memory << 20, VZVirtualMachineConfiguration.maximumAllowedMemorySize)
cfg.cpuCount = min(cpus, VZVirtualMachineConfiguration.maximumAllowedCPUCount)
let console = VZVirtioConsoleDeviceSerialPortConfiguration()
console.attachment = VZFileHandleSerialPortAttachment(fileHandleForReading: nil, fileHandleForWriting: .standardOutput)
cfg.serialPorts = [console]
cfg.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
cfg.socketDevices = [VZVirtioSocketDeviceConfiguration()]
do {
  let disk = try VZDiskImageStorageDeviceAttachment(url: URL(fileURLWithPath: a[3]), readOnly: false, cachingMode: .cached, synchronizationMode: .fsync)
  cfg.storageDevices = [VZVirtioBlockDeviceConfiguration(attachment: disk)]
  try cfg.validate()
} catch { fail("\(error)") }

let vm = VZVirtualMachine(configuration: cfg)
final class Ends: NSObject, VZVirtualMachineDelegate {
  func guestDidStop(_ v: VZVirtualMachine) { exit(0) }
  func virtualMachine(_ v: VZVirtualMachine, didStopWithError e: Error) { fail("stopped: \(e)") }
}
var open: [ObjectIdentifier: VZVirtioSocketConnection] = [:]
func pump(_ from: Int32, _ to: Int32, _ done: @escaping () -> Void) {
  Thread.detachNewThread {
    let n = 1 << 18, b = UnsafeMutableRawPointer.allocate(byteCount: 1 << 18, alignment: 16)
    defer { b.deallocate(); shutdown(to, SHUT_WR); done() }
    while true {
      let r = read(from, b, n)
      if r <= 0 { return }
      var o = 0
      while o < r { let w = write(to, b + o, r - o); if w <= 0 { return }; o += w }
    }
  }
}
final class Port: NSObject, VZVirtioSocketListenerDelegate {
  func listener(_ l: VZVirtioSocketListener, shouldAcceptNewConnection c: VZVirtioSocketConnection, from: VZVirtioSocketDevice) -> Bool {
    let s = socket(AF_UNIX, SOCK_STREAM, 0)
    var at = sockaddr_un()
    at.sun_family = sa_family_t(AF_UNIX)
    let path = a[4] + "_6000"
    guard path.utf8.count < 104 else { print("guest-vm: socket path too long"); return false }
    withUnsafeMutablePointer(to: &at.sun_path) { $0.withMemoryRebound(to: CChar.self, capacity: 104) { _ = strcpy($0, path) } }
    let ok = withUnsafePointer(to: &at) { $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { connect(s, $0, socklen_t(MemoryLayout<sockaddr_un>.size)) } }
    guard ok == 0 else { close(s); return false }
    let id = ObjectIdentifier(c)
    open[id] = c
    let left = DispatchGroup()
    left.enter(); left.enter()
    pump(c.fileDescriptor, s) { left.leave() }
    pump(s, c.fileDescriptor) { left.leave() }
    left.notify(queue: .main) { close(s); c.close(); open[id] = nil }
    return true
  }
}
let ends = Ends(), port = Port(), listener = VZVirtioSocketListener()
vm.delegate = ends
listener.delegate = port
(vm.socketDevices[0] as! VZVirtioSocketDevice).setSocketListener(listener, forPort: 6000)
// The host's pause and run-on. A process that only stops this one would leave the guest running.
signal(SIGUSR1, SIG_IGN)
signal(SIGUSR2, SIG_IGN)
let pause = DispatchSource.makeSignalSource(signal: SIGUSR1, queue: .main), runOn = DispatchSource.makeSignalSource(signal: SIGUSR2, queue: .main)
var held = false
func settle() {
  if held && vm.canPause { vm.pause { _ in settle() } } else if !held && vm.canResume { vm.resume { _ in settle() } }
}
pause.setEventHandler { held = true; settle() }
runOn.setEventHandler { held = false; settle() }
pause.resume()
runOn.resume()
vm.start { if case .failure(let e) = $0 { fail("start: \(e)") } }
Thread.detachNewThread { var b = [UInt8](repeating: 0, count: 64); while read(0, &b, 64) > 0 {}; exit(1) }
RunLoop.main.run()
