#!/bin/sh
# ./check.sh PART...   while working: the tests of these parts only, such as wal or broker
# ./check.sh --main    before merging: brings in the latest main, then checks everything
# ./check.sh           everything, on what is here
set -eu
cd "$(dirname "$0")"
PATH="$HOME/.blood/bin:$PATH"
want="blood 0.0.26"
case "$(blood --version)" in "$want "*) ;; *) echo "need $want, from https://github.com/anomalyco/blood" >&2; exit 1 ;; esac
if [ "${1:-}" = --main ]; then
    git diff --quiet HEAD || { echo "commit your changes first" >&2; exit 1; }
    git fetch origin main
    git merge --no-edit FETCH_HEAD
    shift
fi
blood check
if [ $# -gt 0 ]; then
    for part in "$@"; do blood test "crates/tailbird_$part"; done
    exit
fi
# neither needs the other
blood build tailbird_server.main --release -o tailbird &
build=$!
failed=0
blood test || failed=1
wait $build || failed=1
[ $failed = 0 ] || exit 1
tests/run.py
