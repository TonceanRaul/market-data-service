#!/usr/bin/env bash
# C++ tests, twice: AddressSanitizer + UBSan (memory errors), then ThreadSanitizer (data races in the
# lock-free code). `run-tests.sh bench` runs the parser benchmark instead.
set -euo pipefail
cd "$(dirname "$0")"
CXX=${CXX:-g++}
FLAGS="-std=c++20 -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Werror -pthread"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

if [[ "${1:-}" == bench ]]; then
    $CXX $FLAGS -O3 normalize.cpp book.cpp bench.cpp -o "$out/bench" && "$out/bench"
    exit
fi
for sanitizer in address,undefined thread; do
    echo "== -fsanitize=$sanitizer"
    $CXX $FLAGS -O1 -g -fno-sanitize-recover=all -fsanitize=$sanitizer engine.cpp normalize.cpp book.cpp tests.cpp -o "$out/tests"
    # ThreadSanitizer in older GCC versions fails under the kernel's address randomization: turn it
    # off for the test. (In Docker this needs --security-opt seccomp=unconfined.)
    setarch "$(uname -m)" -R "$out/tests"
done
