// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Dispatches the kernels gen.zig rendered against its data; see gen.zig.
import Metal
import Foundation

let dir = CommandLine.arguments[1]
let device = MTLCreateSystemDefaultDevice()!
let source = try! String(contentsOfFile: dir + "/rendered.metal", encoding: .utf8)
let options = MTLCompileOptions()
let library = try! device.makeLibrary(source: source, options: options)
let queue = device.makeCommandQueue()!
let manifest = try! String(contentsOfFile: dir + "/data/manifest.txt", encoding: .utf8)

func load(_ name: String, _ suffix: String) -> Data { try! Data(contentsOf: URL(fileURLWithPath: "\(dir)/data/\(name).\(suffix)")) }
func buffer(_ d: Data) -> MTLBuffer { d.withUnsafeBytes { device.makeBuffer(bytes: $0.baseAddress!, length: max(d.count, 4), options: .storageModeShared)! } }
func bf16(_ x: UInt16) -> Float { Float(bitPattern: UInt32(x) << 16) }

var failed = false
for line in manifest.split(separator: "\n") {
    let f = line.split(separator: " ").map(String.init)
    let name = f[0]
    let stage = f[1].split(separator: ",").map(String.init)
    let merge = f[2] == "-" ? [] : f[2].split(separator: ",").map(String.init)
    let grid = MTLSize(width: Int(f[3])!, height: Int(f[4])!, depth: Int(f[5])!)
    let threads = Int(f[6])!, shared = Int(f[7])!, outBytes = Int(f[8])!, partialBytes = Int(f[9])!
    let mgrid = MTLSize(width: Int(f[10])!, height: Int(f[11])!, depth: Int(f[12])!)
    let count = Int(f[13])!, outElem = f[14], tolerance = Float(f[15])!
    let out = device.makeBuffer(length: outBytes, options: .storageModeShared)!
    memset(out.contents(), 0, outBytes)
    let partials = device.makeBuffer(length: max(partialBytes, 4), options: .storageModeShared)!
    var named: [String: MTLBuffer] = ["out": out, "partials": partials]
    for n in ["q", "k", "v", "mask", "segments", "seq_starts", "bias"] { named[n] = buffer(load(name, n)) }
    let params = load(name, "params")
    let cmd = queue.makeCommandBuffer()!
    let enc = cmd.makeComputeCommandEncoder()!
    let pso = try! device.makeComputePipelineState(function: library.makeFunction(name: name)!)
    enc.setComputePipelineState(pso)
    for (i, n) in stage.enumerated() { enc.setBuffer(named[n]!, offset: 0, index: i) }
    params.withUnsafeBytes { enc.setBytes($0.baseAddress!, length: params.count, index: stage.count) }
    if shared > 0 { enc.setThreadgroupMemoryLength((shared + 15) / 16 * 16, index: 0) }
    enc.dispatchThreadgroups(grid, threadsPerThreadgroup: MTLSize(width: threads, height: 1, depth: 1))
    if !merge.isEmpty {
        let mpso = try! device.makeComputePipelineState(function: library.makeFunction(name: name + "_merge")!)
        enc.setComputePipelineState(mpso)
        for (i, n) in merge.enumerated() { enc.setBuffer(named[n]!, offset: 0, index: i) }
        params.withUnsafeBytes { enc.setBytes($0.baseAddress!, length: params.count, index: merge.count) }
        enc.dispatchThreadgroups(mgrid, threadsPerThreadgroup: MTLSize(width: 32, height: 1, depth: 1))
    }
    enc.endEncoding()
    cmd.commit()
    cmd.waitUntilCompleted()
    if let e = cmd.error { print("\(name): GPU error \(e)"); failed = true; continue }
    let want = load(name, "want").withUnsafeBytes { Array($0.bindMemory(to: Float.self)) }
    let cpu = load(name, "cpu").withUnsafeBytes { Array($0.bindMemory(to: Float.self)) }
    var got = [Float](repeating: 0, count: count)
    if outElem == "f32" { memcpy(&got, out.contents(), count * 4) } else {
        let p = out.contents().bindMemory(to: UInt16.self, capacity: count)
        for i in 0..<count { got[i] = bf16(p[i]) }
    }
    var worst: Float = 0, worstCpu: Float = 0, nonfinite = 0
    for i in 0..<count {
        if !got[i].isFinite { nonfinite += 1; continue }
        worst = max(worst, abs(got[i] - want[i]))
        worstCpu = max(worstCpu, abs(cpu[i] - want[i]))
    }
    let ok = worst <= tolerance && nonfinite == 0
    if !ok { failed = true }
    print("\(name): max |gpu - f64| = \(worst) (bound \(tolerance)), max |cpu lowering - f64| = \(worstCpu), nonfinite = \(nonfinite) \(ok ? "ok" : "FAIL")")
}
exit(failed ? 1 : 0)
