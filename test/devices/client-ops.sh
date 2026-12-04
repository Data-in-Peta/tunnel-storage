#!/bin/bash
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Runs the file operations of one matrix case on a Linux client through its
# mounted folder and prints key=value results.
# Usage: client-ops.sh <root> [size-MiB] [file-to-read-back]
root=$1 size=${2:-16} readfile=${3:-}
sha() { sha256sum "$1" | cut -d' ' -f1; }
now() { date +%s.%N; }
fail() { echo "status=error $*"; exit 0; }
mkdir -p "$root/a/b/c" || fail mkdir
printf 'small from %s' "$(hostname)" > "$root/a/b/c/small.txt" || fail small
echo "small=$(sha "$root/a/b/c/small.txt")"
tmp=$(mktemp)
dd if=/dev/urandom of="$tmp" bs=1M count="$size" status=none
echo "big_local=$(sha "$tmp")"
s=$(now); cp "$tmp" "$root/big.bin" || fail write; e=$(now)
echo "write_mbps=$(echo "$size/($e-$s)" | bc -l | xargs printf '%.2f')"
s=$(now); echo "big_remote=$(sha "$root/big.bin")"; e=$(now)
echo "read_mbps=$(echo "$size/($e-$s)" | bc -l | xargs printf '%.2f')"
rm -f "$tmp"
printf 'first' > "$root/over.txt"
printf 'second version' > "$root/over.txt" || fail overwrite
echo "over=$(sha "$root/over.txt")"
printf 'moved' > "$root/move.txt" && mv "$root/move.txt" "$root/moved.txt" || fail rename
printf 'deleted' > "$root/gone.txt" && rm "$root/gone.txt" || fail delete
[ -n "$readfile" ] && echo "cross=$(sha "$readfile")"
echo "status=ok"
