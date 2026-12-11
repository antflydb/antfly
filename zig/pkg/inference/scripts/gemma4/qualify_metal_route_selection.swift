// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Run with qualify_metal_route_selection.py on an Apple GPU.
import Foundation
import Metal

guard let dev = MTLCreateSystemDefaultDevice(), let queue = dev.makeCommandQueue() else {
  fatalError("Metal device or command queue unavailable")
}
let source = try String(contentsOfFile: CommandLine.arguments[1], encoding: .utf8)
let pipelines = try [false, true].map { enabled in
  let opts = MTLCompileOptions()
  opts.mathMode = .safe
  if enabled { opts.preprocessorMacros = ["ANTFLY_ORDERED_TOP8_128": NSNumber(value: 1)] }
  let lib = try dev.makeLibrary(source: source, options: opts)
  return try dev.makeComputePipelineState(
    function: lib.makeFunction(name: "antfly_moe_route_select_tg_register")!)
}
let x = dev.makeBuffer(length: 128 * 4, options: .storageModeShared)!
func out() -> MTLBuffer { dev.makeBuffer(length: 8 * 4, options: .storageModeShared)! }
let ids = [out(), out()]
let weights = [out(), out()]
var seed: UInt32 = 0x1280_0008
var total = 0
let scales: [Float] = [1, -0.875, 0, Float.leastNormalMagnitude,
                       Float.greatestFiniteMagnitude, Float.infinity, -Float.infinity, Float.nan]
let cases = 192
for test in 0..<cases {
  let scale: Float = test < 128 ? 0.875 : scales[(test - 128) % scales.count]
  let values = x.contents().assumingMemoryBound(to: Float.self)
  for j in 0..<128 {
    seed = 1_664_525 &* seed &+ 1_013_904_223
    switch test < 128 ? test % 8 : 7 {
    case 0: values[j] = 0
    case 1: values[j] = Float((j + test) % 13 - 6)
    case 2: values[j] = (j < 8 ? 0.99999994 : 1)
    case 3: values[j] = (j == 80 ? 100 : -100)
    case 4: values[j] = (j % 5 == 0 ? Float.nan : Float(j))
    case 5: values[j] = (j == 37 ? Float.infinity : -Float.infinity)
    default: values[j] = Float(Int32(bitPattern: seed)) / 33_554_432
    }
  }
  for i in 0..<2 {
    memset(ids[i].contents(), i == 0 ? 0x55 : 0xaa, 32)
    memset(weights[i].contents(), i == 0 ? 0x55 : 0xaa, 32)
    let cb = queue.makeCommandBuffer()!
    let e = cb.makeComputeCommandEncoder()!
    e.setComputePipelineState(pipelines[i])
    for (j, b) in [x, ids[i], weights[i]].enumerated() { e.setBuffer(b, offset: 0, index: j) }
    [UInt32(1), 128, 8, scale.bitPattern].withUnsafeBytes {
      e.setBytes($0.baseAddress!, length: $0.count, index: 3)
    }
    e.dispatchThreadgroups(
      MTLSize(width: 1, height: 1, depth: 1),
      threadsPerThreadgroup: MTLSize(width: 32, height: 1, depth: 1))
    e.endEncoding()
    cb.commit()
    cb.waitUntilCompleted()
    precondition(cb.status == .completed)
  }
  for outputs in [ids, weights] {
    precondition(
      memcmp(outputs[0].contents(), outputs[1].contents(), 32) == 0,
      "reference mismatch at case \(test)")
    total += 8
  }
  let actualIDs = ids[1].contents().assumingMemoryBound(to: UInt32.self)
  let actualWeights = weights[1].contents().assumingMemoryBound(to: Float.self)
  if test < 128 && (test % 8 == 0 || test % 8 == 1) {
    let expectedIDs = (0..<128).filter { test % 8 == 0 || ($0 + test) % 13 == 12 }
    for i in 0..<8 {
      precondition(actualIDs[i] == expectedIDs[i])
      precondition(abs(actualWeights[i] - 0.125) < 1e-6)
    }
  }
  if test < 128 && test % 8 == 3 {
    let expectedIDs = [80, 0, 1, 2, 3, 4, 5, 6]
    for i in 0..<8 {
      precondition(actualIDs[i] == expectedIDs[i])
      precondition(actualWeights[i] == (i == 0 ? 1 : 0))
    }
  }
}
print("matched \(total) output words across \(cases) cases")
