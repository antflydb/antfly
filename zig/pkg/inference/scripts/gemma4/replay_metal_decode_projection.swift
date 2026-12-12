// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Usage: swift replay_metal_decode_projection.swift shader.metal capture-dir model.gguf tensor-offset gate-up|down|head|router
import Foundation
import Metal

enum Failure: Error { case invalid(String) }
func require(_ condition: Bool, _ detail: String) throws {
    if !condition { throw Failure.invalid(detail) }
}

let args = CommandLine.arguments
try require(args.count == 6, "expected shader, capture directory, GGUF, tensor offset, and projection")
let down = args[5] == "down"
let head = args[5] == "head"
let router = args[5] == "router"
try require(router || head || down || args[5] == "gate-up", "unknown projection")
guard let offset = UInt64(args[4]), let device = MTLCreateSystemDefaultDevice(),
      let queue = device.makeCommandQueue() else { throw Failure.invalid("offset or device") }
typealias Schedule = (name: String, outputsPerGroup: Int, threads: Int)
let k: Int, n: Int, inputName: String, schedules: [Schedule]
switch args[5] {
case "router":
    (k, n, inputName) = (2816, 128, "reference-router-input.f32")
    schedules = [("control_router", 1, 32), ("pinned_router", 2, 128), ("vector_router", 1, 32)]
case "head":
    (k, n, inputName) = (2816, 262144, "reference-head-input.f32")
    schedules = [("native_head", 4, 32), ("pinned_head", 4, 64)]
default:
    (k, n, inputName) = down ? (704, 2816, "reference-layer15-geglu.f32")
                             : (2816, 1408, "reference-layer15-hidden.f32")
    schedules = [("native_projection", 8, 64), ("pinned_projection", 8, 64),
                 ("control_projection", 8, 64), ("rows2_projection", 4, 64),
                 ("rows8_projection", 16, 64), ("rows4_projection", 8, 64)]
}
let rows = (router || head) ? 1 : 8
let root = URL(fileURLWithPath: args[2], isDirectory: true)
func buffer(_ name: String, _ count: Int) throws -> MTLBuffer {
    let data = try Data(contentsOf: root.appendingPathComponent(name))
    try require(data.count == count * 4, name)
    return try data.withUnsafeBytes {
        guard let b = device.makeBuffer(bytes: $0.baseAddress!, length: data.count, options: .storageModeShared)
        else { throw Failure.invalid("allocation") }
        return b
    }
}
let x = try buffer(inputName, k * (down ? 8 : 1))
let ids = try buffer("reference-layer15.u32", 8)
let routes = UnsafeBufferPointer(start: ids.contents().assumingMemoryBound(to: UInt32.self), count: 8)
try require(Set(routes).count == 8 && routes.allSatisfy { $0 < 128 }, "invalid routes")
let stride = router ? n*k*4 : head ? n * (k/256) * 210 : n * (k/32) * 18
guard let weights = device.makeBuffer(length: ((head || router) ? 1 : 128) * stride, options: .storageModeShared) else {
    throw Failure.invalid("weights allocation")
}
let file = try FileHandle(forReadingFrom: URL(fileURLWithPath: args[3]))
for id in (head || router) ? [0] : Array(routes) {
    let start = Int(id) * stride
    try file.seek(toOffset: offset + UInt64(start))
    var copied = 0
    while copied < stride {
        let data = file.readData(ofLength: min(8 << 20, stride - copied))
        try require(!data.isEmpty, "truncated GGUF")
        data.copyBytes(to: weights.contents().advanced(by: start + copied).assumingMemoryBound(to: UInt8.self), count: data.count)
        copied += data.count
    }
}
try file.close()
let options = MTLCompileOptions()
options.preprocessorMacros = ["DOWN": NSNumber(value: down), "N": NSNumber(value: n), "K": NSNumber(value: k)]
let source = try String(contentsOfFile: args[1], encoding: .utf8)
let lib = try device.makeLibrary(source: source, options: options)
let constants = MTLFunctionConstantValues()
var groups: Int16 = router ? 4 : 2
constants.setConstantValue(&groups, type: .short, index: 0)
let names = schedules.map { $0.name }
let pipelines = try names.map {
    try device.makeComputePipelineState(function: lib.makeFunction(name: $0, constantValues: constants))
}
let outputs = try names.map { _ -> MTLBuffer in
    guard let out = device.makeBuffer(length: rows*n*4, options: .storageModeShared) else {
        throw Failure.invalid("output allocation")
    }
    return out
}
guard let bias = device.makeBuffer(length: n*4, options: .storageModeShared) else { throw Failure.invalid("bias") }
memset(bias.contents(), 0, n*4)
print("iteration,implementation,gpu_us")
for r in 0..<32 {
    for order in 0..<names.count {
        let i = (r + order) % names.count
        guard let c = queue.makeCommandBuffer(), let e = c.makeComputeCommandEncoder() else {
            throw Failure.invalid("command encoder")
        }
        e.setComputePipelineState(pipelines[i])
        let bindings = router ? [x, weights, bias, outputs[i]] : [x, weights, outputs[i], ids]
        for (index, b) in bindings.enumerated() { e.setBuffer(b, offset: 0, index: index) }
        if i != 1 {
            let params = router ? [UInt32(k), UInt32(n)] : [1, UInt32(k), UInt32(n), UInt32(k/256)]
            params.withUnsafeBytes { e.setBytes($0.baseAddress!, length: $0.count, index: 4) }
        }
        let schedule = schedules[i]
        e.dispatchThreadgroups(MTLSize(width: n/schedule.outputsPerGroup, height: rows, depth: 1),
                               threadsPerThreadgroup: MTLSize(width: schedule.threads, height: 1, depth: 1))
        e.endEncoding()
        c.commit()
        c.waitUntilCompleted()
        try require(c.status == .completed, String(describing: c.error))
        if r >= 4 { print("\(r),\(names[i]),\((c.gpuEndTime-c.gpuStartTime)*1e6)") }
    }
}
let a = outputs[0].contents().assumingMemoryBound(to: Float.self)
let b = outputs[1].contents().assumingMemoryBound(to: Float.self)
if router {
    let expectedIDs = Array(routes)
    for (i, out) in outputs.enumerated() {
        let logits = out.contents().assumingMemoryBound(to: Float.self)
        let sorted = (0..<n).sorted { logits[$0] == logits[$1] ? $0 < $1 : logits[$0] > logits[$1] }
        try require(sorted.prefix(8).map(UInt32.init) == expectedIDs, names[i] + " changed expert selection")
    }
    let vec = outputs[2].contents().assumingMemoryBound(to: Float.self)
    let error = (0..<n).map { abs(Double(vec[$0]) - Double(a[$0])) }.max()!
    FileHandle.standardError.write(Data("router_top8_exact=true max_abs_vector_vs_control=\(error)\n".utf8))
}
if !head && !router {
    let graph = try buffer(down ? "reference-down.f32" : "reference-gate-up.f32", n*rows)
    let expected = graph.contents().assumingMemoryBound(to: Float.self)
    var error = 0.0, magnitude = 0.0
    for j in 0..<(n*rows) {
        let delta = Double(expected[j]) - Double(b[j])
        error += delta*delta
        magnitude += Double(expected[j])*Double(expected[j])
    }
    let relative = sqrt(error/magnitude)
    FileHandle.standardError.write(Data("pinned_replay_vs_graph_relative_l2=\(relative)\n".utf8))
    try require(relative <= 0.00003, "pinned replay differs from captured graph")
    for i in [0, 3, 4, 5] {
        try require(memcmp(outputs[i].contents(), outputs[2].contents(), n*rows*4) == 0, names[i] + " differs from frozen Antfly")
    }
}
var differences = 0, diff = 0.0, norm = 0.0
for j in 0..<(n*rows) {
    try require(a[j].isFinite && b[j].isFinite, "nonfinite result")
    if a[j].bitPattern != b[j].bitPattern { differences += 1 }
    let delta = Double(a[j]) - Double(b[j])
    diff += delta*delta
    norm += Double(b[j])*Double(b[j])
}
try require(norm > 0, "zero reference output")
FileHandle.standardError.write(Data("words=\(rows*n) different=\(differences) relative_l2=\(sqrt(diff/norm))\n".utf8))
