// Starts one virtual machine of the lab with Virtualization.framework and stays
// in front of it until it ends. One process, one machine: SIGKILL is the power
// cut, SIGTERM the power button. SIGUSR1 freezes the machine and SIGUSR2 lets it
// go on, as SIGSTOP and SIGCONT do with QEMU.
//
//   swiftc -O -swift-version 5 -target arm64-apple-macos15.0 vm.swift -o outlive-vm
//   codesign -s - --entitlements entitlements.plist -f outlive-vm
//
//   outlive-vm check
//   outlive-vm wire DIR NAME       one frame out and one back, without a machine
//   outlive-vm run NAME --dir DIR --keep DIR --cpus N --memory MIB
//                  --disk NBD-URL... [--seed ISO] [--nat MAC] [--lab MAC] [--nested]
//
// In --keep: NAME.efi (the firmware's variables), NAME.id (who the machine is),
// NAME.console (what it prints, run after run). In --dir, which has a short
// path: NAME.vm (its end of the lab network, whose other end NAME.sw is made by
// `wire`).
//
// Compiled, signed, and `check` run on macOS 27.3. Never run with an image.

import Foundation
import Virtualization

struct Wrong: Error, CustomStringConvertible {
    let description: String
    init(_ what: String) { description = what }
}

func say(_ what: String) {
    print(what)
    fflush(stdout)
}

/// The disk of a machine: `fault` on the other end. The guest's flushes are
/// sent on. After an error the framework connects again by itself, which the
/// guest does not notice.
func disk(_ url: String) throws -> VZStorageDeviceConfiguration {
    guard let url = URL(string: url) else { throw Wrong("\(url) is no URL") }
    try VZNetworkBlockDeviceStorageDeviceAttachment.validate(url)
    let attachment = try VZNetworkBlockDeviceStorageDeviceAttachment(
        url: url, timeout: 60, isForcedReadOnly: false, synchronizationMode: .full)
    attachment.delegate = disks
    return VZVirtioBlockDeviceConfiguration(attachment: attachment)
}

final class Disks: NSObject, VZNetworkBlockDeviceStorageDeviceAttachmentDelegate {
    func attachmentWasConnected(_ attachment: VZNetworkBlockDeviceStorageDeviceAttachment) {
        say("disk connected: \(attachment.url)")
    }

    func attachment(
        _ attachment: VZNetworkBlockDeviceStorageDeviceAttachment, didEncounterError error: Error
    ) {
        say("disk failed: \(attachment.url): \(error)")
    }
}

let disks = Disks()

/// The machine's end of the lab network: a datagram socket bound to NAME.vm
/// and connected to the switch's NAME.sw. One datagram is one frame.
func wire(_ dir: String, _ name: String) throws -> FileHandle {
    func at(_ path: String) throws -> sockaddr_un {
        var address = sockaddr_un()
        address.sun_family = sa_family_t(AF_UNIX)
        let room = MemoryLayout.size(ofValue: address.sun_path)
        guard path.utf8.count < room else { throw Wrong("\(path): a socket's path has less than \(room) bytes") }
        withUnsafeMutableBytes(of: &address.sun_path) { $0.copyBytes(from: path.utf8) }
        return address
    }
    func done(_ result: Int32, _ what: String) throws {
        if result != 0 { throw Wrong("\(what): \(String(cString: strerror(errno)))") }
    }
    let socket = Darwin.socket(AF_UNIX, SOCK_DGRAM, 0)
    guard socket >= 0 else { throw Wrong("no socket") }
    let (mine, theirs) = ("\(dir)/\(name).vm", "\(dir)/\(name).sw")
    unlink(mine)
    let length = socklen_t(MemoryLayout<sockaddr_un>.size)
    var address = try at(mine)
    try withUnsafePointer(to: &address) {
        try $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { try done(bind(socket, $0, length), mine) }
    }
    address = try at(theirs)
    try withUnsafePointer(to: &address) {
        try $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { try done(connect(socket, $0, length), theirs) }
    }
    // A Mac gives such a socket room for two frames. The receiver should have
    // four times what the sender has (VZFileHandleNetworkDeviceAttachment.h).
    for (option, bytes) in [(SO_SNDBUF, Int32(1 << 20)), (SO_RCVBUF, Int32(4 << 20))] {
        var bytes = bytes
        try done(setsockopt(socket, SOL_SOCKET, option, &bytes, 4), "the socket's room")
    }
    return FileHandle(fileDescriptor: socket, closeOnDealloc: true)
}

func card(_ mac: String, _ attachment: VZNetworkDeviceAttachment) throws -> VZNetworkDeviceConfiguration {
    guard let address = VZMACAddress(string: mac) else { throw Wrong("\(mac) is no hardware address") }
    let card = VZVirtioNetworkDeviceConfiguration()
    card.macAddress = address
    card.attachment = attachment
    return card
}

struct Asked {
    var name = "", dir = ".", keep = ".", cpus = 2, memory: UInt64 = 2048
    var disks: [String] = [], seed: String?, nat: String?, lab: String?, nested = false

    init(_ words: [String]) throws {
        var words = words[...]
        guard let name = words.popFirst() else { throw Wrong("no name") }
        self.name = name
        while let word = words.popFirst() {
            if word == "--nested" { nested = true; continue }
            guard let value = words.popFirst() else { throw Wrong("\(word) needs a value") }
            switch word {
            case "--dir": dir = value
            case "--keep": keep = value
            case "--cpus": cpus = Int(value) ?? 0
            case "--memory": memory = UInt64(value) ?? 0
            case "--disk": disks.append(value)
            case "--seed": seed = value
            case "--nat": nat = value
            case "--lab": lab = value
            default: throw Wrong("not understood: \(word)")
            }
        }
    }
}

/// `wired` is false for a check: the switch need not be there.
func configuration(_ asked: Asked, wired: Bool = true) throws -> VZVirtualMachineConfiguration {
    let of = { (kind: String) in URL(fileURLWithPath: "\(asked.keep)/\(asked.name).\(kind)") }
    let files = FileManager.default

    let platform = VZGenericPlatformConfiguration()
    if asked.nested {
        guard VZGenericPlatformConfiguration.isNestedVirtualizationSupported else {
            throw Wrong("this Mac gives no nested virtualization (an M3 or later does)")
        }
        platform.isNestedVirtualizationEnabled = true
    }
    if let known = try? Data(contentsOf: of("id")), let id = VZGenericMachineIdentifier(dataRepresentation: known) {
        platform.machineIdentifier = id
    } else {
        try platform.machineIdentifier.dataRepresentation.write(to: of("id"))
    }

    let firmware = VZEFIBootLoader()
    firmware.variableStore = files.fileExists(atPath: of("efi").path)
        ? VZEFIVariableStore(url: of("efi"))
        : try VZEFIVariableStore(creatingVariableStoreAt: of("efi"), options: [])

    if !files.fileExists(atPath: of("console").path) { files.createFile(atPath: of("console").path, contents: nil) }
    let console = VZVirtioConsoleDeviceSerialPortConfiguration()
    console.attachment = try VZFileSerialPortAttachment(url: of("console"), append: true)

    let machine = VZVirtualMachineConfiguration()
    machine.platform = platform
    machine.bootLoader = firmware
    machine.cpuCount = asked.cpus
    machine.memorySize = asked.memory << 20
    machine.serialPorts = [console]
    machine.entropyDevices = [VZVirtioEntropyDeviceConfiguration()]
    machine.storageDevices = try asked.disks.map(disk)
    if let seed = asked.seed {
        let image = try VZDiskImageStorageDeviceAttachment(url: URL(fileURLWithPath: seed), readOnly: true)
        machine.storageDevices.append(VZVirtioBlockDeviceConfiguration(attachment: image))
    }
    if let nat = asked.nat { machine.networkDevices.append(try card(nat, VZNATNetworkDeviceAttachment())) }
    if let lab = asked.lab, wired {
        let end = try wire(asked.dir, asked.name)
        machine.networkDevices.append(try card(lab, VZFileHandleNetworkDeviceAttachment(fileHandle: end)))
    }
    try machine.validate()
    return machine
}

final class Watch: NSObject, VZVirtualMachineDelegate {
    func guestDidStop(_ machine: VZVirtualMachine) {
        say("stopped")
        exit(0)
    }

    func virtualMachine(_ machine: VZVirtualMachine, didStopWithError error: Error) {
        say("stopped by an error: \(error)")
        exit(1)
    }

    func virtualMachine(
        _ machine: VZVirtualMachine, networkDevice: VZNetworkDevice, attachmentWasDisconnectedWithError error: Error
    ) {
        say("a card lost its network: \(error)")
    }
}

func run(_ asked: Asked) throws -> Never {
    let machine = VZVirtualMachine(configuration: try configuration(asked))
    let watch = Watch()
    machine.delegate = watch
    machine.start { result in
        if case .failure(let error) = result {
            say("not started: \(error)")
            exit(1)
        }
        say("started")
    }
    let said = { (what: String) in
        { (result: Result<Void, Error>) in
            if case .failure(let error) = result { say("not \(what): \(error)") } else { say(what) }
        }
    }
    let buttons = [
        (SIGTERM, { try? machine.requestStop() }),
        (SIGUSR1, { machine.pause(completionHandler: said("frozen")) }),
        (SIGUSR2, { machine.resume(completionHandler: said("going on")) }),
    ].map { (number: Int32, press: @escaping () -> Void) -> DispatchSourceSignal in
        signal(number, SIG_IGN)
        let button = DispatchSource.makeSignalSource(signal: number, queue: .main)
        button.setEventHandler(handler: press)
        button.resume()
        return button
    }
    withExtendedLifetime((machine, watch, buttons)) { dispatchMain() }
}

/// What this Mac can do, and whether the framework takes a machine like the
/// lab's. Nothing is started and nothing connects.
func check() throws {
    say("macOS \(ProcessInfo.processInfo.operatingSystemVersionString)")
    say("virtual machines: \(VZVirtualMachine.isSupported)")
    say("nested: \(VZGenericPlatformConfiguration.isNestedVirtualizationSupported)")
    say("processors at most: \(VZVirtualMachineConfiguration.maximumAllowedCPUCount)")
    say("memory at most: \(VZVirtualMachineConfiguration.maximumAllowedMemorySize >> 20) MiB")
    let urls = [
        "nbd+unix:///w1?socket=/tmp/outlive/nbd.sock", "nbd://127.0.0.1:10809/w1",
        "nbd+unix:///?socket=/tmp/outlive/nbd.sock", "unix:/tmp/outlive/nbd.sock",
    ]
    for text in urls {
        do {
            guard let url = URL(string: text) else { throw Wrong("no URL") }
            try VZNetworkBlockDeviceStorageDeviceAttachment.validate(url)
            say("taken: \(text)")
        } catch {
            // Only the first is the lab's: `configuration` below refuses a Mac that does not take that.
            say("not taken by this macOS, and not needed: \(text)")
        }
    }
    let dir = NSTemporaryDirectory() + "outlive-vm-check-\(getpid())"
    try FileManager.default.createDirectory(atPath: dir, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(atPath: dir) }
    let asked = try Asked(
        ["w1", "--dir", dir, "--keep", dir, "--cpus", "3", "--memory", "3072", "--disk", urls[0], "--nested",
         "--nat", "02:00:00:00:01:21", "--lab", "02:00:00:00:02:21"])
    _ = try configuration(asked, wired: false)
    say("a nested machine with its disk on \(urls[0]): valid")
}

/// The lab network without a machine: a frame to everybody, and one back.
func hello(_ dir: String, _ name: String) throws {
    let end = try wire(dir, name)
    let frame = [UInt8](repeating: 0xff, count: 6) + [2, 0, 0, 0, 0, 1, 0x88, 0xb5] + Array("hello".utf8)
    guard send(end.fileDescriptor, frame, frame.count, 0) == frame.count else { throw Wrong("nothing was sent") }
    var wait = timeval(tv_sec: 5, tv_usec: 0)
    setsockopt(end.fileDescriptor, SOL_SOCKET, SO_RCVTIMEO, &wait, socklen_t(MemoryLayout<timeval>.size))
    var back = [UInt8](repeating: 0, count: 2000)
    let length = recv(end.fileDescriptor, &back, back.count, 0)
    guard length > 14 else { throw Wrong("nothing came back") }
    say(String(decoding: back[14..<length], as: UTF8.self))
}

do {
    let words = Array(CommandLine.arguments.dropFirst())
    switch words.first {
    case "check": try check()
    case "wire" where words.count == 3: try hello(words[1], words[2])
    case "run": try run(Asked(Array(words.dropFirst())))
    default: throw Wrong("say check, wire or run")
    }
} catch {
    FileHandle.standardError.write("outlive-vm: \(error)\n".data(using: .utf8)!)
    exit(1)
}
