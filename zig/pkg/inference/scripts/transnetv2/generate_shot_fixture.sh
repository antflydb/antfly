#!/bin/sh
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Generate src/testdata/video/three-shots.webm: three synthetic 3 s shots
# (lavfi testsrc2, smptehdbars, mandelbrot) joined by hard cuts at 3.0 s and
# 6.0 s, 96x54 VP9 at 25 fps, no audio. The shot-boundary tests expect cuts
# at those times. libvpx output is not guaranteed byte-identical across
# versions; the committed file's SHA-256 is recorded in the testdata README.
set -eu
out="${1:-$(dirname "$0")/../../src/testdata/video/three-shots.webm}"
ffmpeg -hide_banner -loglevel error -y \
  -f lavfi -i "testsrc2=size=96x54:rate=25:duration=3" \
  -f lavfi -i "smptehdbars=size=96x54:rate=25:duration=3" \
  -f lavfi -t 3 -i "mandelbrot=size=96x54:rate=25" \
  -filter_complex "[0:v][1:v][2:v]concat=n=3:v=1:a=0,format=yuv420p[v]" \
  -map "[v]" -c:v libvpx-vp9 -b:v 0 -crf 40 -g 25 -row-mt 0 -threads 1 -an "$out"
