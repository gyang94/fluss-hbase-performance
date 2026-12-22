#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: $0 {load|run} {fluss|hbase2} [-P file] [-p key=value] [-threads N] [-target N] [-s]" >&2
    exit 2
}

action=${1:-}
case $action in
    load) phase=-load ;;
    run)  phase=-t ;;
    *) usage ;;
esac
case ${2:-} in
    fluss)  engine=fluss; binding=benchmark.fluss.FlussBinding ;;
    hbase2) engine=hbase; binding=benchmark.hbase.HBaseBinding ;;
    *) usage ;;
esac
shift 2

root=$(cd "$(dirname "$0")/.." && pwd)
target="$root/benchmark-$engine/target"
if [[ ! -d "$target/lib" ]]; then
    echo "Build the project with mvn clean verify first" >&2
    exit 1
fi
cp="$target/*:$target/lib/*"
if [[ $engine == hbase && -n ${HBASE_CONF_DIR:-} ]]; then
    cp="$HBASE_CONF_DIR:$cp"
fi
# Keep the original -P paths working after moving the profiles.
args=("$@")
scenario=
for ((i=1; i<$#; i++)); do
    if [[ ${args[i-1]} == -p && ${args[i]} == scenario=* ]]; then
        scenario=${args[i]#scenario=}
    elif [[ ${args[i-1]} == -P ]]; then
        case ${args[i]} in
            workloads/batch_get|./workloads/batch_get|"$root/workloads/batch_get") args[i]="$root/workloads/B04.properties" ;;
            workloads/prefix_scan|./workloads/prefix_scan|"$root/workloads/prefix_scan") args[i]="$root/workloads/P01.properties" ;;
        esac
    fi
done
if (( $# )); then set -- "${args[@]}"; fi
properties=(-P "$root/workloads/events")
properties+=(-P "$root/conf/$engine.properties")
local_config="$root/conf/$engine.local.properties"
if [[ -f "$local_config" ]]; then
    properties+=(-P "$local_config")
fi
# -p scenario=ID is shorthand for loading the same profile as first-wave.sh.
case $scenario in
    I01|B04|P01|U01|M01|M02) properties+=(-P "$root/workloads/$scenario.properties") ;;
esac

mkdir -p "$root/outputs/runs"
log="$root/outputs/runs/$(date +%Y%m%d-%H%M%S)-$engine-$action-$$.log"
echo "Log: $log" >&2
java -cp "$cp" site.ycsb.Client "$phase" -db "$binding" "${properties[@]}" "$@" 2>&1 | tee "$log"

# YCSB 0.17 can exit zero after an argument, worker or cleanup failure.
grep -q '^\[BENCHMARK-DONE\]' "$log"
if grep -Eq '^\[BENCHMARK-ERROR\]|Exception in thread "' "$log"; then
    exit 1
fi
