#!/usr/bin/env bash
# Single-GPU correctness check on original GLiDE weights. Never modifies the base.
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 MODEL_DIR NEW_RESULT_DIR" >&2
  exit 2
fi
format=${QAT_FORMAT:-q8_0}
[[ "$format" == q8_0 || "$format" == q4_k ]] || exit 2
model=$(realpath "$1")
root=$(realpath -m "$2")
fixture=$(cd "$(dirname "$0")/../testdata/finetune/glide" && pwd)
train=${TRAIN_GLIDE:-zig-out/bin/train-glide}
merge=${MERGE_GLIDE:-zig-out/bin/merge-glide}
[[ -x "$train" && -x "$merge" && -f "$model/decision_config.json" ]] || exit 2
mkdir "$root"
sha256sum "$train" "$merge" "$fixture"/routing_*.jsonl > "$root/inputs.sha256"
for mode in ptq qat; do
  jq -n --arg model "$model" --arg data "$fixture" --arg out "$root/$mode" --arg mode "$mode" --arg format "$format" '
    {model_dir:$model,train_file:($data+"/routing_train.jsonl"),
     eval_file:($data+"/routing_eval.jsonl"),output_dir:$out,method:"lora",
     rank:4,alpha:3,batch_size:8,epochs:1,learning_rate:0.001,
     qat:{format:$format,mode:$mode,start_step:(if $mode=="qat" then 1 else 0 end)}}' > "$root/$mode.json"
  "$train" "$root/$mode.json" > "$root/$mode.log" 2>&1
  "$merge" "$model" "$root/$mode" "$root/$mode-merged" > "$root/$mode-merge.log" 2>&1
  sha256sum "$root/$mode-merged/qat/projections.gguf" "$root/$mode/adapter_model.safetensors" >> "$root/exports.sha256"
  # Initial readout metrics use a fresh session and no trainable adapter.
  jq --arg dir "$root/$mode-merged" --arg out "$root/$mode-reload" '
    del(.qat) | .model_dir=$dir | .output_dir=$out | .method="readout"' "$root/$mode.json" > "$root/$mode-reload.json"
  "$train" "$root/$mode-reload.json" > "$root/$mode-reload.log" 2>&1
done
jq -n --slurpfile p "$root/ptq/report.json" --slurpfile q "$root/qat/report.json" \
  --slurpfile pr "$root/ptq-reload/report.json" --slurpfile qr "$root/qat-reload/report.json" '
    def check($a;$b;$active):
      if $a.updates != 3 or $a.qat_updates != $active or $a.backend!="cuda" or $b.backend!="cuda"
         or $a.world_size!=1 or $b.world_size!=1 or $a.final_eval.rows!=12 or $b.initial_eval.rows!=12
         or ($a.step_nll|length)!=3 or any($a.step_nll[]; (isfinite|not))
         or ($a.final_eval.nll|isfinite|not) or ($b.initial_eval.nll|isfinite|not)
      then error("unexpected training or reload metrics") else
      {mode:$a.qat.mode,updates:$a.updates,qat_updates:$a.qat_updates,targets:$a.target_weights,
       simulated:$a.final_eval,reloaded:$b.initial_eval,
       nll_gap:(($a.final_eval.nll-$b.initial_eval.nll)|fabs)} end;
    if $p[0].qat.mode!="ptq" or $q[0].qat.mode!="qat" or ($q[0].target_weights|length)==0
       or $p[0].step_nll[0] != $q[0].step_nll[0] or $p[0].target_weights != $q[0].target_weights
       or $p[0].step_nll == $q[0].step_nll
    then error("unmatched initialization or inactive simulation") else
       [check($p[0];$pr[0];0),check($q[0];$qr[0];2)] end' | tee "$root/comparison.json"
# The dense serving GEMMs and the split training GEMMs have different rounding.
jq -e 'all(.[]; .nll_gap <= 0.01)' "$root/comparison.json" >/dev/null
if cmp -s "$root/ptq/adapter_model.safetensors" "$root/qat/adapter_model.safetensors"; then
  echo "expected different trained adapter factors" >&2
  exit 1
fi

# A single full-batch step scores the entire training fixture before Adam.
# Compare the CPU deployment baseline with the active CUDA QAT objective.
for mode in ptq qat; do
  jq --arg out "$root/readout-$mode" '
    .output_dir=$out | .method="readout" | .batch_size=24 | .qat.start_step=0
  ' "$root/$mode.json" > "$root/readout-$mode.json"
  "$train" "$root/readout-$mode.json" > "$root/readout-$mode.log" 2>&1
done
jq -es '
  .[0].initial_train == .[1].initial_train and .[0].initial_eval == .[1].initial_eval and
  .[0].qat_updates == 0 and .[1].qat_updates == 1 and
  ((.[1].initial_train.nll - .[1].step_nll[0]) | fabs) < 0.0001
' "$root"/readout-{ptq,qat}/report.json >/dev/null
