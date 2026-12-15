struct Params {
    kv_len: u32, heads: u32, kv_heads: u32, head_dim: u32,
    key_row: u32, value_row: u32, page_size: u32, page_unit: u32,
    window: u32, chunks: u32, scale: f32, device_len: u32,
}
fn antfly_dw_exp(x: f32) -> f32 {
    if (x < -87.3) { return 0.0; }
    let xc: f32 = min(max(x, -87.3), 88.37);
    let n: f32 = floor(fma(xc, 1.44269504088896341, 0.5));
    let r: f32 = fma(n, 2.12194440e-4, fma(n, -0.693359375, xc));
    var p: f32 = 1.9875691500e-4;
    p = fma(p, r, 1.3981999507e-3);
    p = fma(p, r, 8.3334519073e-3);
    p = fma(p, r, 4.1665795894e-2);
    p = fma(p, r, 1.6666665459e-1);
    p = fma(p, r, 5.0000001201e-1);
    let y: f32 = (fma((p * r), r, r) + 1.0);
    let scale: f32 = bitcast<f32>(u32((i32(n) + 127) << 23u));
    return (y * scale);
}
fn antfly_dw_k(index: u32) -> f32 {
    let pair = unpack2x16float(bitcast<u32>(k[index >> 1u]));
    return select(pair.x, pair.y, (index & 1u) == 1u);
}
fn antfly_dw_v(index: u32) -> f32 {
    let pair = unpack2x16float(bitcast<u32>(v[index >> 1u]));
    return select(pair.x, pair.y, (index & 1u) == 1u);
}
fn antfly_dw_row(j: u32) -> u32 {
    if (p.page_size == 0u) { return j; }
    let entry = pages[j / p.page_size];
    let base = select(entry, entry * p.page_size, p.page_unit == 0u);
    return base + j % p.page_size;
}
@group(0) @binding(0) var<storage, read> q: array<f32>;
@group(0) @binding(1) var<storage, read> k: array<f32>;
@group(0) @binding(2) var<storage, read> v: array<f32>;
@group(0) @binding(3) var<storage, read> pages: array<u32>;
@group(0) @binding(4) var<storage, read_write> out: array<f32>;
@group(0) @binding(5) var<storage, read_write> scratch: array<f32>;
@group(0) @binding(6) var<storage, read> steps: array<u32>;
@group(0) @binding(7) var<uniform> p: Params;
var<workgroup> sq: array<f32, 512>;
var<workgroup> sp: array<f32, 128>;
var<workgroup> kr: array<u32, 128>;
var<workgroup> lanes: array<f32, 8>;
var<workgroup> red: array<f32, 1024>;

@compute @workgroup_size(256)
fn tile_decode_attention_partial(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {
    let chunk = group.x;
    let h = group.y;
    let hd: u32 = p.head_dim;
    let g: u32 = h / (p.heads / p.kv_heads); let kv_len: u32 = select(p.kv_len, steps[2], p.device_len != 0u);
    let lo: u32 = select(0u, kv_len - p.window, p.window != 0u && kv_len > p.window);
    let begin: u32 = max(chunk * 128u, lo);
    let end: u32 = min((chunk + 1u) * 128u, kv_len);
    let n: u32 = select(0u, end - begin, end > begin);
    for (var e: u32 = tid; e < hd; e = e + 256u) { sq[e] = q[h * hd + e]; }
    workgroupBarrier();
    let lane = tid & 31u;
    let warp = tid >> 5u;
    let kl = min(32u, max(2u, hd / 64u));
    let key_sub = lane / kl;
    let sl = lane % kl;
    let per = 32u / kl;
    let score_rounds = (n + 8u * per - 1u) / (8u * per);
    for (var r: u32 = 0u; r < score_rounds; r = r + 1u) {
        let slot = (r * 8u + warp) * per + key_sub;
        var s: f32 = 0.0;
        var kr_keep: u32 = 0u;
        if (slot < n) {
            let kr_row: u32 = antfly_dw_row(begin + slot); let kb: u32 = kr_row * p.key_row + g * hd;
            kr_keep = kr_row;
            for (var quad: u32 = sl; quad < hd / 4u; quad = quad + kl) { let e = quad * 4u; let k4 = vec4<f32>(k[kb + e], k[kb + e + 1u], k[kb + e + 2u], k[kb + e + 3u]); s = fma(sq[e], k4.x, s); s = fma(sq[e + 1u], k4.y, s); s = fma(sq[e + 2u], k4.z, s); s = fma(sq[e + 3u], k4.w, s); }
        }
        red[tid] = s;
        workgroupBarrier();
        if (sl == 0u && slot < n) {
            var t: array<f32, 32>;
            for (var l: u32 = 0u; l < kl; l = l + 1u) { t[l] = red[tid + l]; }
            for (var width: u32 = kl >> 1u; width > 0u; width = width >> 1u) {
                for (var l: u32 = 0u; l < width; l = l + 1u) { t[l] = (t[l] + t[l + width]); }
            }
            sp[slot] = t[0] * p.scale;
            kr[slot] = kr_keep;
        }
        workgroupBarrier();
    }

    workgroupBarrier();
    var local_max: f32 = -0x1.fffffep+127f;
    for (var slot: u32 = tid; slot < n; slot = slot + 256u) {
        local_max = max(local_max, sp[slot]);
    }
    red[tid] = local_max;
    workgroupBarrier();
    { let v = max(red[tid], red[tid ^ 16u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = max(red[tid], red[tid ^ 8u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = max(red[tid], red[tid ^ 4u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = max(red[tid], red[tid ^ 2u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = max(red[tid], red[tid ^ 1u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    if ((tid & 31u) == 0u) { lanes[tid >> 5u] = red[tid]; }
    workgroupBarrier();
    var chunk_max: f32 = lanes[0];
    for (var w: u32 = 1u; w < 8u; w = w + 1u) { chunk_max = max(chunk_max, lanes[w]); }
    workgroupBarrier();

    var local_sum: f32 = 0.0;
    for (var slot: u32 = tid; slot < n; slot = slot + 256u) {
        let pe: f32 = antfly_dw_exp((sp[slot] - chunk_max));
        sp[slot] = pe;
        local_sum = (local_sum + pe);
    }
    red[tid] = local_sum;
    workgroupBarrier();
    { let v = (red[tid] + red[tid ^ 16u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = (red[tid] + red[tid ^ 8u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = (red[tid] + red[tid ^ 4u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = (red[tid] + red[tid ^ 2u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    { let v = (red[tid] + red[tid ^ 1u]); workgroupBarrier(); red[tid] = v; }
    workgroupBarrier();
    if ((tid & 31u) == 0u) { lanes[tid >> 5u] = red[tid]; }
    workgroupBarrier();
    var chunk_sum: f32 = lanes[0];
    for (var w: u32 = 1u; w < 8u; w = w + 1u) { chunk_sum = (chunk_sum + lanes[w]); }
    workgroupBarrier();
    let blocks: u32 = hd / 4u;
    let groups: u32 = 256u / blocks;
    let blk: u32 = tid / groups;
    let grp: u32 = tid % groups;
    let e0: u32 = blk * 4u;
    var acc0: f32 = 0.0;
    var acc1: f32 = 0.0;
    var acc2: f32 = 0.0;
    var acc3: f32 = 0.0;
    for (var slot: u32 = grp; slot < n; slot = slot + groups) {
        let vb: u32 = kr[slot] * p.value_row + g * hd + e0;
        let w: f32 = sp[slot];
        let v4 = vec4<f32>(v[vb], v[vb + 1u], v[vb + 2u], v[vb + 3u]);
        acc0 = fma(w, v4.x, acc0);
        acc1 = fma(w, v4.y, acc1);
        acc2 = fma(w, v4.z, acc2);
        acc3 = fma(w, v4.w, acc3);
    }
    red[tid * 4u] = acc0;
    red[tid * 4u + 1u] = acc1;
    red[tid * 4u + 2u] = acc2;
    red[tid * 4u + 3u] = acc3;
    workgroupBarrier();
    if (grp == 0u) {
        var t: array<f32, 32>;
        for (var c: u32 = 0u; c < 4u; c = c + 1u) {
            for (var x: u32 = 0u; x < groups; x = x + 1u) { t[x] = red[(tid + x) * 4u + c]; }
            for (var width: u32 = groups >> 1u; width > 0u; width = width >> 1u) {
                for (var x: u32 = 0u; x < width; x = x + 1u) { t[x] = (t[x] + t[x + width]); }
            }
            red[tid * 4u + c] = t[0];
        }
        acc0 = red[tid * 4u];
        acc1 = red[tid * 4u + 1u];
        acc2 = red[tid * 4u + 2u];
        acc3 = red[tid * 4u + 3u];
    }
    if (grp == 0u) {
        if (p.chunks <= 1u) {
            out[h * hd + e0] = (acc0 / chunk_sum);
            out[h * hd + e0 + 1u] = (acc1 / chunk_sum);
            out[h * hd + e0 + 2u] = (acc2 / chunk_sum);
            out[h * hd + e0 + 3u] = (acc3 / chunk_sum);
        } else {
            let sb: u32 = (h * p.chunks + chunk) * (hd + 2u) + e0;
            scratch[sb] = acc0;
            scratch[sb + 1u] = acc1;
            scratch[sb + 2u] = acc2;
            scratch[sb + 3u] = acc3;
        }
    }
    if (tid == 0u && p.chunks > 1u) {
        scratch[(h * p.chunks + chunk) * (hd + 2u) + hd] = chunk_max;
        scratch[(h * p.chunks + chunk) * (hd + 2u) + hd + 1u] = chunk_sum;
    }
}
@group(0) @binding(0) var<storage, read> partials: array<f32>;
@group(0) @binding(1) var<storage, read_write> combined: array<f32>;
@group(0) @binding(2) var<uniform> cp: Params;

@compute @workgroup_size(256)
fn tile_decode_attention_combine(@builtin(workgroup_id) group: vec3<u32>, @builtin(local_invocation_index) tid: u32) {
    let h = group.y;
    let hd: u32 = cp.head_dim;
    let base: u32 = h * cp.chunks * (cp.head_dim + 2u);
    var big: f32 = -0x1.fffffep+127f;
    for (var c: u32 = 0u; c < cp.chunks; c = c + 1u) { big = max(big, partials[base + c * (hd + 2u) + hd]); }
    var total: f32 = 0.0;
    for (var c: u32 = 0u; c < cp.chunks; c = c + 1u) { total = fma(partials[base + c * (hd + 2u) + hd + 1u], antfly_dw_exp((partials[base + c * (hd + 2u) + hd] - big)), total); }
    for (var e: u32 = tid; e < hd; e = e + 256u) {
        var value: f32 = 0.0;
        for (var c: u32 = 0u; c < cp.chunks; c = c + 1u) { value = fma(partials[base + c * (hd + 2u) + e], antfly_dw_exp((partials[base + c * (hd + 2u) + hd] - big)), value); }
        combined[h * hd + e] = (value / total);
    }
}
