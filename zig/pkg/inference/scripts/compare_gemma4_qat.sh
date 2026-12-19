#!/usr/bin/env bash
# Offline analysis of two native recipe outputs. Lower NLL is better.
set -euo pipefail
if [[ $# != 2 ]]; then
    echo "usage: $0 PTQ_ROOT QAT_ROOT" >&2
    exit 2
fi
for d in "$1" "$2"; do
    (cd "$d" && jq -r '
        [.floating.sha256,"merged/model.safetensors"],
        [.gguf.sha256,"gguf/model.gguf"],
        [.adapter_sha256,"adapter/adapter_model.safetensors"]
        | (.[0] | ltrimstr("sha256:"))+"  "+.[1]' sft_report.json | sha256sum -c - >&2)
done
jq -n --slurpfile p "$1/sft_report.json" --slurpfile q "$2/sft_report.json" \
    --slurpfile pc "$1/checkpoint.json" --slurpfile qc "$2/checkpoint.json" '
    def matched: .identity | del(.plan.config.mode,.plan.config.start_step);
    def row($name; $r; $key):
        {run:$name, artifact:$key, peak_process_rss_bytes:$r.peak_process_rss_bytes,
         training_seconds:$r.training_seconds} + $r[$key];
    $p[0] as $p | $q[0] as $q |
    if ($pc[0]|matched) != ($qc[0]|matched) or
       $pc[0].fingerprint != $p.fingerprint or $qc[0].fingerprint != $q.fingerprint or
       $p.plan.config.mode != "ptq" or $q.plan.config.mode != "qat" or
       $p.resumed_step != 0 or $q.resumed_step != 0 or
       $p.optimizer_step != $q.optimizer_step or $q.total_qat_updates < 1 or
       $p.gguf.bytes != $q.gguf.bytes or $p.gguf.backend != $q.gguf.backend
    then error("expected two matched, uninterrupted PTQ and QAT runs") else . end |
    0.01 as $tol |
    {nll_tolerance:$tol, updates:$q.optimizer_step,
     training_overhead_percent:(100*($q.training_seconds/$p.training_seconds-1)),
     ptq_minus_float_nll:($p.gguf.nll-$p.floating.nll),
     qat_minus_ptq_nll:($q.gguf.nll-$p.gguf.nll),
     interpretation:(if $p.gguf.nll <= $p.floating.nll+$tol then "No PTQ loss beyond tolerance"
        elif $q.gguf.nll < $p.gguf.nll-$tol then "Lower QAT NLL on this split"
        else "No QAT improvement beyond tolerance" end),
     results:[row("PTQ";$p;"floating"),row("PTQ";$p;"gguf"),row("QAT";$q;"floating"),row("QAT";$q;"gguf")]}'

