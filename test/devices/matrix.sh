#!/bin/bash
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Permutation test on the real devices: every client (Linux mount, Windows
# drives) x main/replica encryption x file operation, plus replica down and
# back, main storage offline and server restart. Checks the result on both
# storages and prints a table. Partitions stay mounted.
#
# Usage: ST_DEV=/path/to/st-dev.sh [ST_CLIENTS="nuc laptop"] test/devices/matrix.sh [size-MiB]
# ST_DEV must accept "<device> ssh <cmd>" and "<device> scp <local> <remote>"
# for: server storage storage2 nuc laptop laptop2.
set -u
DEV=${ST_DEV:-/tmp/st-dev.sh}
SIZE=${1:-16}
HERE=$(cd "$(dirname "$0")" && pwd)
RUN=matrix-$(date +%H%M%S)
S1CFG='~/.config/storage-tunnel/storage.yaml'
S2CFG='/home/pk/.config/storage-tunnel/storage.yaml'
SPATH=/var/lib/raw/metadata
read -r -a CLIENTS <<<"${ST_CLIENTS:-nuc laptop laptop2}"
declare -A KIND=([nuc]=linux [laptop]=windows [laptop2]=windows)
declare -A ROOT=([nuc]=/home/user/StorageTunnel/metadata [laptop]='R:' [laptop2]='R:')
PASS=0 FAIL=0
REPORT=()

log() { printf '%s %s\n' "$(date +%T)" "$*" >&2; }
ok() { PASS=$((PASS + 1)); REPORT+=("PASS  $*"); }
bad() { FAIL=$((FAIL + 1)); REPORT+=("FAIL  $*"); log "FAIL $*"; }
check() { # check <description> <condition-result 0/1>
	if [ "$2" = 0 ]; then ok "$1"; else bad "$1"; fi
}

# cpath <client> <relative path with />
cpath() {
	if [ "${KIND[$1]}" = windows ]; then
		printf '%s\\%s' "${ROOT[$1]}" "${2//\//\\}"
	else
		printf '%s/%s' "${ROOT[$1]}" "$2"
	fi
}

client_ops() { # client_ops <client> <relative dir> [relative file to read]
	local c=$1 dir=$2 rf=${3:-} rfp=""
	[ -n "$rf" ] && rfp=$(cpath "$c" "$rf")
	if [ "${KIND[$c]}" = windows ]; then
		"$DEV" "$c" ssh "powershell -NoProfile -ExecutionPolicy Bypass -File C:\\Users\\Public\\st-client-ops.ps1 -Root \"$(cpath "$c" "$dir")\" -SizeMiB $SIZE -ReadFile \"$rfp\"" 2>&1 | tr -d '\r'
	else
		"$DEV" "$c" ssh "bash /tmp/st-client-ops.sh '$(cpath "$c" "$dir")' $SIZE '$rfp'" 2>&1
	fi
}

client_write() { # client_write <client> <relative file> <text>
	local c=$1 p
	p=$(cpath "$c" "$2")
	if [ "${KIND[$c]}" = windows ]; then
		"$DEV" "$c" ssh "powershell -NoProfile -Command \"try { Set-Content -NoNewline -Path '$p' -Value '$3' -ErrorAction Stop; 'ok' } catch { 'error ' + \$_.Exception.Message }\"" 2>&1 | tr -d '\r'
	else
		"$DEV" "$c" ssh "printf '%s' '$3' > '$p' && echo ok || echo error" 2>&1
	fi
}

client_list() { # client_list <client>: lists the drive root, "ok" or "error"
	local c=$1
	if [ "${KIND[$c]}" = windows ]; then
		"$DEV" "$c" ssh "powershell -NoProfile -Command \"if (Test-Path R:\\) { try { Get-ChildItem R:\\ -ErrorAction Stop | Out-Null; 'ok' } catch { 'error' } } else { 'nodrive' }\"" 2>&1 | tr -d '\r'
	else
		"$DEV" "$c" ssh "findmnt -n '${ROOT[$c]}' >/dev/null || { echo nodrive; exit; }; timeout 20 ls '${ROOT[$c]}' >/dev/null 2>&1 && echo ok || echo error" 2>&1
	fi
}

# rsha <storage|storage2> <relative path>: sha256 or MISSING
rsha() { "$DEV" "$1" ssh "sha256sum '$SPATH/$2' 2>/dev/null | cut -d' ' -f1 || true" 2>/dev/null | grep -E '^[0-9a-f]{64}$' || echo MISSING; }
rexists() { "$DEV" "$1" ssh "test -e '$SPATH/$2' && echo yes || echo no" 2>/dev/null; }
sha_of() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
# eventually <seconds> <command...>: 0 once the command succeeds (replicas
# are caught up at the next replica check, 10 s by default).
eventually() {
	local until=$(($(date +%s) + $1)); shift
	until "$@"; do
		[ "$(date +%s)" -ge "$until" ] && return 1
		sleep 3
	done
}
replica_kept() { [ "$(rexists storage2 "$1/move.txt")$(rexists storage2 "$1/moved.txt")$(rexists storage2 "$1/gone.txt")" = yesyesyes ]; }
has_sha() { [ "$(rsha "$1" "$2")" = "$3" ]; }

set_encrypt() { # set_encrypt <on|off> <on|off>
	log "encryption: main $1, replica $2"
	"$DEV" storage ssh "/opt/storage-tunnel/bin/storage encrypt $1 -config $S1CFG" >/dev/null 2>&1
	"$DEV" storage2 ssh "/opt/storage-tunnel/bin/storage encrypt $2 -config $S2CFG" >/dev/null 2>&1
	sleep 25 # agents reload, clients re-check replicas (10s interval)
}

setup() {
	log "run $RUN: clients ${CLIENTS[*]}, ${SIZE} MiB files"
	for c in "${CLIENTS[@]}"; do
		if [ "${KIND[$c]}" = windows ]; then
			"$DEV" "$c" scp "$HERE/client-ops.ps1" 'C:/Users/Public/st-client-ops.ps1' || { echo "cannot reach $c" >&2; exit 1; }
		else
			"$DEV" "$c" scp "$HERE/client-ops.sh" /tmp/st-client-ops.sh || { echo "cannot reach $c" >&2; exit 1; }
		fi
		check "$c: drive mounted and listable" "$([ "$(client_list "$c")" = ok ]; echo $?)"
	done
}

# Phase 1: encryption combinations x clients x operations.
matrix() {
	local me re combo copied prev c dir out
	for me in on off; do
		for re in on off; do
			combo="main-$me-replica-$re"
			copied=1
			[ "$me" = on ] && [ "$re" = off ] && copied=0
			set_encrypt "$me" "$re"
			prev=""
			for c in "${CLIENTS[@]}"; do
				dir="$RUN/$combo/$c"
				log "$combo: $c"
				out=$(client_ops "$c" "$dir" "${prev:+$RUN/$combo/$prev/big.bin}")
				declare -A r=()
				while IFS='=' read -r k v; do [ -n "$k" ] && r[$k]=$v; done <<<"$out"
				local tag="$combo $c"
				if [ "${r[status]:-}" != ok ]; then
					bad "$tag: client operations (${r[status]:-no answer}) $(echo "$out" | tail -1)"
					prev=""
					continue
				fi
				ok "$tag: create, write, overwrite, rename, delete (write ${r[write_mbps]} MB/s, read ${r[read_mbps]} MB/s)"
				check "$tag: read back through mount" "$([ "${r[big_local]}" = "${r[big_remote]}" ]; echo $?)"
				if [ -n "$prev" ]; then
					check "$tag: reads $prev's file" "$([ "${r[cross]:-}" = "${PREVSHA}" ]; echo $?)"
				fi
				check "$tag: main has files" "$([ "$(rsha storage "$dir/big.bin")" = "${r[big_local]}" ] && [ "$(rsha storage "$dir/a/b/c/small.txt")" = "${r[small]}" ] && [ "$(rsha storage "$dir/over.txt")" = "${r[over]}" ]; echo $?)"
				check "$tag: main applied rename and delete" "$([ "$(rexists storage "$dir/moved.txt")$(rexists storage "$dir/move.txt")$(rexists storage "$dir/gone.txt")" = yesnono ]; echo $?)"
				if [ $copied = 1 ]; then
					check "$tag: replica has copies" "$([ "$(rsha storage2 "$dir/big.bin")" = "${r[big_local]}" ] && [ "$(rsha storage2 "$dir/a/b/c/small.txt")" = "${r[small]}" ] && [ "$(rsha storage2 "$dir/over.txt")" = "${r[over]}" ]; echo $?)"
					# Deletes are not copied; a rename is caught up under the new
					# name while the replica keeps the old one.
					check "$tag: replica kept deleted and old names, caught up the rename" "$(eventually 40 replica_kept "$dir"; echo $?)"
				else
					check "$tag: no copies over plain link to replica" "$([ "$(rexists storage2 "$dir")" = no ]; echo $?)"
				fi
				prev=$c
				PREVSHA=${r[big_local]}
				unset r
			done
		done
	done
	set_encrypt on on
}

# Phase 2: replica down, writes continue; replica back, copies resume.
replica_down_up() {
	local c
	log "replica down"
	"$DEV" storage2 ssh 'sudo -n systemctl stop storage-tunnel-storage' >/dev/null
	sleep 15
	for c in "${CLIENTS[@]}"; do
		check "replica down: $c writes" "$([ "$(client_write "$c" "$RUN/down-$c.txt" "down $c")" = ok ]; echo $?)"
	done
	"$DEV" storage2 ssh 'sudo -n systemctl start storage-tunnel-storage' >/dev/null
	log "replica back"
	sleep 25
	for c in "${CLIENTS[@]}"; do
		check "replica down: main has $c's file" "$([ "$(rsha storage "$RUN/down-$c.txt")" = "$(sha_of "down $c")" ]; echo $?)"
		check "replica back: replica caught up $c's file written while it was down" "$(eventually 40 has_sha storage2 "$RUN/down-$c.txt" "$(sha_of "down $c")"; echo $?)"
		check "replica back: $c writes" "$([ "$(client_write "$c" "$RUN/up-$c.txt" "up $c")" = ok ]; echo $?)"
		check "replica back: replica has $c's file" "$([ "$(rsha storage2 "$RUN/up-$c.txt")" = "$(sha_of "up $c")" ]; echo $?)"
	done
}

# Phase 3: main storage offline; drives stay, requests fail; recovery by itself.
main_offline() {
	local c
	log "main storage offline"
	"$DEV" storage ssh 'sudo -n systemctl stop storage-tunnel-storage' >/dev/null
	sleep 10
	for c in "${CLIENTS[@]}"; do
		check "main offline: $c keeps the drive, requests fail" "$([ "$(client_list "$c")" = error ]; echo $?)"
	done
	"$DEV" storage ssh 'sudo -n systemctl start storage-tunnel-storage' >/dev/null
	log "main storage back"
	sleep 25
	for c in "${CLIENTS[@]}"; do
		check "main back: $c lists without restart" "$([ "$(client_list "$c")" = ok ]; echo $?)"
		check "main back: $c writes" "$([ "$(client_write "$c" "$RUN/back-$c.txt" "back $c")" = ok ]; echo $?)"
		check "main back: replica has $c's file" "$([ "$(rsha storage2 "$RUN/back-$c.txt")" = "$(sha_of "back $c")" ]; echo $?)"
	done
}

# Phase 4: server restart; everything reconnects by itself.
server_restart() {
	local c
	log "server restart"
	"$DEV" server ssh 'systemctl restart storage-tunnel-server' >/dev/null
	sleep 35
	for c in "${CLIENTS[@]}"; do
		check "server restart: $c writes" "$([ "$(client_write "$c" "$RUN/srv-$c.txt" "srv $c")" = ok ]; echo $?)"
		check "server restart: main and replica have $c's file" "$([ "$(rsha storage "$RUN/srv-$c.txt")" = "$(sha_of "srv $c")" ] && [ "$(rsha storage2 "$RUN/srv-$c.txt")" = "$(sha_of "srv $c")" ]; echo $?)"
	done
	"$DEV" server ssh '/opt/storage-tunnel/bin/server status -config /etc/storage-tunnel/server.yaml' >&2
}

cleanup() {
	log "cleanup"
	"$DEV" nuc ssh "rm -rf '${ROOT[nuc]}/$RUN'" >/dev/null 2>&1
	"$DEV" storage2 ssh "rm -rf '$SPATH/$RUN'" >/dev/null 2>&1
	for c in "${CLIENTS[@]}"; do
		if [ "${KIND[$c]}" = windows ]; then
			"$DEV" "$c" ssh 'del C:\Users\Public\st-client-ops.ps1' >/dev/null 2>&1
		else
			"$DEV" "$c" ssh 'rm -f /tmp/st-client-ops.sh' >/dev/null 2>&1
		fi
	done
}

setup
matrix
replica_down_up
main_offline
server_restart
cleanup
printf '%s\n' "${REPORT[@]}"
echo "passed $PASS, failed $FAIL"
[ "$FAIL" = 0 ]
