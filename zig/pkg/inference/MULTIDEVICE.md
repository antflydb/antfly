# Multi-Device Inference

Antfly’s graph executor can split a graph across compute backends supplied by the caller in the same process. The experimental Gemma 4 A4B Metal benchmark also runs contiguous layer ranges on separate hosts over SSH. The executor builds on the partitioning system described in [GRAPH.md](GRAPH.md).

## A4B over SSH

The [A4B pipeline benchmark](scripts/gemma4/benchmark_a4b_pipeline.py) launches a native generation process on each Mac. The first stage embeds the prompt and subsequent token IDs. Each stage executes its assigned layers and retains its own paged KV state. The last stage applies the final norm and language-model head and returns the greedy token. Each boundary carries FP32 hidden rows in binary over stdio. The coordinator verifies the checkpoint digest, tokenized prompt, stage boundaries and frame positions.

Each host needs a local copy of the same Q4_0 checkpoint. Workers use resident weights by default. To stream experts on a memory-constrained Mac, pass `--streamed-stage INDEX MIB` with the zero-based worker index and its memory budget. Use repeatable `--stage-memory-limit INDEX POOL MIB` to override a shared host, backend, combined, kv or scratch limit on one worker. The timing receipt records the explicit limits for each worker. The coordinator runs one fixed-length greedy request with F16 KV. It accepts text, an image or a video. For media, supply one path per host in worker order and install the matching vision projector alongside the decoder on each host. The directory must select the GGUF supplied for that worker so the loaded decoder matches the verified file. With `--share-media-prompt`, the first worker prepares the visual embeddings and sends the expanded prompt length and digest to the other workers.

For a two-Mac 15/15 split, supply absolute paths valid on each named host. Use a fresh output directory for each run.

```sh
python3 scripts/gemma4/benchmark_a4b_pipeline.py \
  --worker local "$LOCAL_ANTFLY" "$LOCAL_GGUF" 15 \
  --worker stinkbug "$REMOTE_ANTFLY" "$REMOTE_GGUF" 30 \
  --prompt 'Explain in two concise sentences why LSM trees are useful for write-heavy databases.' \
  --tokens 128 --out-dir results/a4b-two-mac
```

A single worker ending at layer 30 supplies the unpartitioned eager control. The JSON result records token IDs, checkpoint verification, startup, prefill and decode wall time. Compare token IDs across placements before interpreting throughput.

For the verified four-Mac placement, list Spiderbeetle, the local Mac, Stinkbug and Wolfspider in that order, with exclusive end layers `1`, `11`, `21` and `30`. Add `--streamed-stage 0 6144` to fit the first stage on 16 GiB Spiderbeetle. Worker binaries can be the standalone inference executable or the packaged CLI named `antfly`. This placement reproduced all 16 unpartitioned output IDs in the short text fixture. [Worker configuration and token IDs](scripts/gemma4/qualification/a4b-metal-four-host-29-16.json)

## Architecture

```
graph → planParallel(config) → DevicePartitionPlan → executeMultiDevice(plan, mesh)
```

1. **Device Mesh** defines the available devices
2. **Parallel Strategy** decides how to split the graph
3. **Multi-Device Executor** runs partitions sequentially across devices
4. **Collective Ops** synchronize tensors between devices (all-reduce, all-gather)
5. **Sharding Specs** describe how weights are split across devices

## Device Mesh

`src/graph/device_mesh.zig`

An ordered set of `(DeviceId, ComputeBackend)` pairs representing physical or logical devices:

```
DeviceMesh { devices: [
    (0, metal_backend,  .metal,  "gpu:0"),
    (1, native_backend, .native, "cpu:0"),
] }
```

Provides `device(id)`, `deviceCount()`, and `devicesOfKind(kind)` queries. The mesh is passed to the executor at runtime — the graph IR itself stays device-agnostic.

## Parallel Strategies

`src/graph/parallel_strategy.zig`

Three strategies, selected via `ParallelConfig`:

| Strategy | How it splits | Use case |
|----------|--------------|----------|
| `single` | All nodes on device 0 | Default / single-GPU |
| `pipeline` | Splits at attention layer boundaries, assigns stages round-robin to devices | Large models that don't fit on one device |
| `tensor` | Replicates graph on all devices with sharded weights + collective sync points | Latency-sensitive inference |

`planParallel(allocator, graph, config)` returns a `DevicePartitionPlan` that extends the base `PartitionPlan` with per-partition device assignments.

## Multi-Device Executor

`src/graph/multi_executor.zig`

Executes a `DevicePartitionPlan` by walking partitions in order:

1. For each partition, resolve its assigned device from the mesh
2. Transfer external inputs (cross-partition tensors) via CPU-mediated `toFloat32`/`fromFloat32`. On Apple Silicon unified memory this is effectively a memcpy
3. Execute the partition's nodes through the target device's `ComputeBackend`
4. Thread `ExecState` across partitions (e.g., `attention_layer` counter continues from the previous partition)

Returns `MultiExecutionResult` with output tensors and which device produced each.

**Current limitation**: Partitions execute sequentially. True pipeline overlap (stage N+1 starts while N finishes) would require `std.Thread` and is not yet implemented.

## Weight Sharding

`src/graph/sharding.zig`

Describes how weight tensors are split for tensor parallelism without modifying the graph:

```zig
ShardDim = enum { column, row, replicate }
ShardRule { name_pattern: []const u8, dim: ShardDim }
ShardingSpec { rules: []const ShardRule, num_shards: u16 }
```

- **Column split**: Divides the output dimension (used for Q/K/V/gate/up projections)
- **Row split**: Divides the input dimension (used for O/down projections)
- **Replicate**: Full copy on each device (used for norms, embeddings)

`gptTensorParallelSpec(num_shards)` returns a pre-built spec for standard GPT-style transformer weight layouts. Rules match on weight name substrings (e.g., `"q_proj"`, `"v_proj"`).

## Collective Operations

`src/graph/collective_ops.zig`

Synchronization primitives for tensor parallelism:

- **All-reduce sum**: Each device contributes a tensor, receives the element-wise sum. Used after row-sharded linear layers to combine partial results.
- **All-gather**: Concatenates shards along a dimension to reconstruct the full tensor.

Both are CPU-mediated: download from each device to f32, perform the collective, upload results back. On unified memory architectures this avoids actual data movement.

## Generation Pipeline Integration

`src/pipelines/generation.zig`

Multi-device inference is opt-in. `NativeGenerationPipeline` has optional `device_mesh` and `parallel_config` fields. In `graphForward`:

- If `device_mesh` is set and `parallel_config` requests a real non-`single` strategy across multiple devices: build a `DevicePartitionPlan` via `planParallel`, then execute through `multi_executor.executeMultiDevice`
- Otherwise: stay on the normal single-device path through `interpreter.execute`

Single-device `--backend metal` runs do not opportunistically partition the graph.

The output is transferred to f32 from whichever device produced it, then the last-position logits are sliced and returned.

## Key Files

| File | Purpose |
|------|---------|
| `src/graph/device_mesh.zig` | Device topology abstraction |
| `src/graph/parallel_strategy.zig` | Strategy planning (single/pipeline/tensor) |
| `src/graph/multi_executor.zig` | Cross-device partition execution |
| `src/graph/sharding.zig` | Weight sharding specs and slicing |
| `src/graph/collective_ops.zig` | All-reduce, all-gather primitives |
| `src/graph/partition.zig` | Base partitioning (extended with `device_id`) |
| `src/pipelines/generation.zig` | Opt-in multi-device in generation pipeline |

## Future Work

- **Native Metal multi-device**: Replace CPU-mediated transfers with Metal's native multi-device primitives when available.
- **Pipeline overlap**: Run consecutive pipeline stages concurrently via `std.Thread` for true pipeline parallelism.
- **Graph-level collective nodes**: Currently collectives are executor-boundary operations. Promoting them to graph nodes would enable the compiler passes to optimize around them.
- **Distributed training**: Compose collective ops with gradient all-reduce for data-parallel training (see [FINETUNING.md](finetuning/FINETUNING.md)).
