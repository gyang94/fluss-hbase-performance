#!/usr/bin/env bash
# One step per invocation so a baseline can be saved or restored between steps.
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
    echo "Usage: bash bin/first-wave.sh {check|baseline|I01|B04|P01|U01|M01|M02} [1|2|3] [table-prefix]" >&2
    exit 2
}

step=${1:-}
round=${2:-1}
[[ $# -le 3 && $round =~ ^[123]$ ]] || usage
table=wave1_r$round
case $step in
    check) table=wave1_check ;;
    I01|baseline|B04|P01|U01|M01|M02) ;;
    *) usage ;;
esac

# YCSB reads the shared defaults directly. Read only values needed to
# coordinate separate processes (rounds, warm-up and the small-table check).
numeric_property() {
    local file=$1 key=$2 value
    value=$(awk -F= -v key="$key" '
        /^[[:space:]]*[#!]/ { next }
        { name = $1; sub(/^[[:space:]]+/, "", name); sub(/[[:space:]]+$/, "", name) }
        name == key { v = substr($0, index($0, "=") + 1) }
        END { sub(/^[[:space:]]+/, "", v); sub(/[[:space:]]+$/, "", v); print v }
    ' "$file")
    if [[ ! $value =~ ^(0|[1-9][0-9]*)$ ]]; then
        echo "Invalid $key in $file" >&2
        return 1
    fi
    echo "$value"
}

events=workloads/events
seed=$(numeric_property "$events" seed)
seed=$((seed + round - 1))
offset=$(numeric_property "$events" warmup.seed.offset)
warmup_seed=$((seed + offset))
common=(-s -p "table=${3:-$table}")
if [[ -n ${THREADS:-} ]]; then
    common+=(-threads "$THREADS")
fi
if [[ $step == check ]]; then
    rows=$(numeric_property "$events" check.recordcount)
    batches=$(numeric_property "$events" check.operationcount)
    verify=$(numeric_property "$events" check.verifypercent)
    threads=${THREADS:-$(numeric_property "$events" threadcount)}
    if [[ ! $threads =~ ^[1-9][0-9]*$ ]] || (( rows < threads || batches < threads || verify > 100 )); then
        echo "Check requires positive threadcount, at least one row and batch per thread, and check.verifypercent in [0,100]" >&2
        exit 2
    fi
    common+=(-p "recordcount=$rows")
elif [[ -n ${INSERT_ROWS:-} ]]; then
    common+=(-p "recordcount=$INSERT_ROWS")
fi
if [[ -n ${WRITE_MODE:-} ]]; then
    common+=(-p "write.mode=$WRITE_MODE")
fi

run_case() {
    local engine=$1 scenario=$2
    shift 2
    bin/ycsb.sh run "$engine" "${common[@]}" -P "workloads/$scenario.properties" "$@"
}

engines=(fluss hbase2)
if [[ $round == 2 ]]; then engines=(hbase2 fluss); fi
for engine in "${engines[@]}"; do
    case $step in
        I01|baseline|check)
            bin/ycsb.sh load "$engine" "${common[@]}" -P workloads/I01.properties -p "seed=$seed"
            if [[ $step == check ]]; then
                run_case "$engine" B04 -p "seed=$seed" -p maxexecutiontime=0 \
                    -p "verifypercent=$verify" -p "operationcount=$batches"
            fi
            ;;
        U01)
            run_case "$engine" U01 -p "seed=$seed"
            ;;
        M01|M02)
            # Warm-up writes change the table. Give both engines the same separate request budget.
            warmup=${MIXED_WARMUP_OPS:-$(numeric_property "workloads/$step.properties" warmup.operationcount)}
            if [[ ! $warmup =~ ^(0|[1-9][0-9]*)$ ]]; then
                echo "Invalid MIXED_WARMUP_OPS" >&2
                exit 2
            fi
            if [[ $warmup != 0 ]]; then
                run_case "$engine" "$step" -p "seed=$warmup_seed" -p "operationcount=$warmup"
            fi
            main=(-p "seed=$seed")
            if [[ -n ${MIXED_OPS:-} ]]; then main+=(-p "operationcount=$MIXED_OPS"); fi
            run_case "$engine" "$step" "${main[@]}"
            ;;
        B04|P01)
            warmup=$(numeric_property "workloads/$step.properties" warmup.seconds)
            if [[ $warmup != 0 ]]; then
                run_case "$engine" "$step" -p "seed=$warmup_seed" -p "maxexecutiontime=$warmup" -p operationcount=0
            fi
            run_case "$engine" "$step" -p "seed=$seed"
            ;;
    esac
done
