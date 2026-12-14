#!/bin/bash
# Copyright 2026 the Spiral authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The SDK gate's Kotlin step: when a change touches Spiral's FFI (bindings/matrix-sdk-ffi/src/spiral_* or matrixrtc.rs), compile the generated
# Kotlin bindings, so a Kotlin name clash fails here, not in the Android build (`SpiralFeedViewValue::List` shadowing
# `kotlin.collections.List` merged on 2026-12-02 because the gate built only Swift and the host).
#
#   contrib/spiral/check-kotlin-bindings-if-touched.sh [--no-build] [<base>]
#
# Run it from the checkout's root as one more step of the SDK gate (after nextest, the matrixrtc tests, clippy and audit).
# <base> defaults to spiral/main; the change is everything since the merge base with it, committed or not, plus new files.
# With neither in it the step prints `kotlin bindings: skipped` and exits 0. Otherwise it runs the components fork's
# Tools/Release/check-kotlin-bindings.sh on this checkout: 0 ok, 1 the bindings don't compile, 2 a setup problem. Pass
# --no-build when the gate already built matrix-sdk-ffi for the host (debug), and it takes that library.
#
# Needs the sibling checkout ../matrix-rust-components-kotlin at or after its spiral/main f80ffe9 (or SPIRAL_KOTLIN_COMPONENTS
# naming another one), a JDK 17 and Gradle's cache from one build of that repository or the Android app. Cargo runs with
# -j ${SPIRAL_CARGO_JOBS:-6} under nice.

set -euo pipefail

no_build=()
[ "${1:-}" = --no-build ] && { no_build=(--no-build); shift; }
base=${1:-spiral/main}
root=$(git rev-parse --show-toplevel)
cd "$root"

merge_base=$(git merge-base "$base" HEAD) || { echo "kotlin bindings: no merge base with $base" >&2; exit 2; }
touched=$({ git diff --name-only "$merge_base"; git ls-files --others --exclude-standard; } \
    | grep -E '^bindings/matrix-sdk-ffi/src/(spiral_|matrixrtc\.rs$)' | sort -u || true)
if [ -z "$touched" ]; then
    echo "kotlin bindings: skipped (no change to Spiral's FFI, bindings/matrix-sdk-ffi/src/spiral_* or matrixrtc.rs, since $base)"
    exit 0
fi
echo "kotlin bindings: checking, the change touches $(echo "$touched" | paste -sd ' ' -)"

components=${SPIRAL_KOTLIN_COMPONENTS:-$(dirname "$root")/matrix-rust-components-kotlin}
check=$components/Tools/Release/check-kotlin-bindings.sh
[ -x "$check" ] || { echo "kotlin bindings: no $check; put matrix-rust-components-kotlin's spiral/main (f80ffe9 or later) there, or set SPIRAL_KOTLIN_COMPONENTS to such a checkout" >&2; exit 2; }

SPIRAL_CARGO_JOBS=${SPIRAL_CARGO_JOBS:-6} nice -n 10 "$check" ${no_build[@]+"${no_build[@]}"} "$root"
