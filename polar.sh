#!/usr/bin/env bash
#
# polar.sh
#
# Streaming MCP SSE Chunk Boundary Reassembly with Backpressure Backoff.
#
# This script implements a robust SSE (Server-Sent Events) frame reassembler
# that handles chunk boundary splits, enforces backpressure via exponential
# backoff when the internal buffer exceeds high-water marks, and emits
# deterministic, canonical JSON frames to stdout.
#
# Usage:
#   ./polar.sh <input_file>
#
# Input format:
#   A file containing raw SSE byte chunks separated by a special delimiter
#   line: "===CHUNK_BOUNDARY==="
#
# Output:
#   One JSON object per reassembled SSE event, written to stdout.
#   Each object has the shape:
#     {
#       "event": "<event_type>",
#       "data": "<reassembled_data>",
#       "id": "<event_id>",
#       "retry": <retry_ms_or_null>,
#       "backoff_applied": <bool>,
#       "backoff_ms": <int>
#     }

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
readonly HIGH_WATER_MARK=65536   # 64 KiB
readonly LOW_WATER_MARK=16384    # 16 KiB
readonly BASE_BACKOFF_MS=100
readonly MAX_BACKOFF_MS=10000
readonly BACKOFF_MULTIPLIER=2

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------
declare -A current_event=()
declare -a data_lines=()
current_event_id=""
current_retry_ms=""
backoff_applied=false
backoff_ms=0
buffer_size=0
backoff_level=0

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

reset_event_state() {
    current_event=()
    data_lines=()
    current_event_id=""
    current_retry_ms=""
    backoff_applied=false
    backoff_ms=0
    buffer_size=0
    backoff_level=0
}

apply_backpressure() {
    if (( buffer_size > HIGH_WATER_MARK )); then
        backoff_applied=true
        backoff_ms=$(( BASE_BACKOFF_MS * (BACKOFF_MULTIPLIER ** backoff_level) ))
        if (( backoff_ms > MAX_BACKOFF_MS )); then
            backoff_ms=$MAX_BACKOFF_MS
        fi
        backoff_level=$(( backoff_level + 1 ))
    elif (( buffer_size < LOW_WATER_MARK )); then
        backoff_level=0
    fi
}

emit_event() {
    local event_type="message"
    local data=""
    local id=""
    local retry=""

    if [[ -n "${current_event[event]:-}" ]]; then
        event_type="${current_event[event]}"
    fi

    if [[ ${#data_lines[@]} -gt 0 ]]; then
        data=$(IFS=$'\n'; echo "${data_lines[*]}")
    fi

    if [[ -n "$current_event_id" ]]; then
        id="$current_event_id"
    fi

    if [[ -n "$current_retry_ms" ]]; then
        retry="$current_retry_ms"
    fi

    # Build JSON output
    local json
    json=$(python3 -c "
import json, sys
event = sys.argv[1]
data = sys.argv[2]
eid = sys.argv[3]
retry = sys.argv[4]
backoff_applied = sys.argv[5] == 'true'
backoff_ms = int(sys.argv[6])
obj = {
    'event': event,
    'data': data,
    'id': eid if eid else None,
    'retry': int(retry) if retry else None,
    'backoff_applied': backoff_applied,
    'backoff_ms': backoff_ms
}
print(json.dumps(obj, ensure_ascii=False))
" "$event_type" "$data" "$id" "$retry" "$backoff_applied" "$backoff_ms")

    echo "$json"
    reset_event_state
}

process_sse_line() {
    local line="$1"

    # Skip empty lines (event dispatch)
    if [[ -z "$line" ]]; then
        if [[ ${#data_lines[@]} -gt 0 || -n "${current_event[event]:-}" || -n "$current_event_id" || -n "$current_retry_ms" ]]; then
            apply_backpressure
            emit_event
        fi
        return
    fi

    # Skip comments
    if [[ "$line" == \#* ]]; then
        return
    fi

    # Parse field
    local field value
    if [[ "$line" == *":"* ]]; then
        field="${line%%:*}"
        value="${line#*:}"
        # Strip leading space from value if present
        if [[ "$value" == " "* ]]; then
            value="${value:1}"
        fi
    else
        field="$line"
        value=""
    fi

    case "$field" in
        event)
            current_event[event]="$value"
            ;;
        data)
            data_lines+=("$value")
            buffer_size=$(( buffer_size + ${#value} + 1 ))
            ;;
        id)
            current_event_id="$value"
            ;;
        retry)
            current_retry_ms="$value"
            ;;
        *)
            # Unknown fields are ignored per SSE spec
            ;;
    esac
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

main() {
    if [[ $# -ne 1 ]]; then
        echo "Usage: $0 <input_file>" >&2
        exit 1
    fi

    local input_file="$1"

    if [[ ! -f "$input_file" ]]; then
        echo "Error: Input file '$input_file' not found." >&2
        exit 1
    fi

    reset_event_state

    local in_chunk=false
    local chunk_lines=()

    while IFS= read -r line || [[ -n "$line" ]]; do
        if [[ "$line" == "===CHUNK_BOUNDARY===" ]]; then
            # Process accumulated chunk lines
            if [[ ${#chunk_lines[@]} -gt 0 ]]; then
                for cl in "${chunk_lines[@]}"; do
                    process_sse_line "$cl"
                done
                chunk_lines=()
            fi
            in_chunk=false
            continue
        fi

        chunk_lines+=("$line")
    done < "$input_file"

    # Process any remaining lines
    if [[ ${#chunk_lines[@]} -gt 0 ]]; then
        for cl in "${chunk_lines[@]}"; do
            process_sse_line "$cl"
        done
    fi

    # Emit final event if pending
    if [[ ${#data_lines[@]} -gt 0 || -n "${current_event[event]:-}" || -n "$current_event_id" || -n "$current_retry_ms" ]]; then
        apply_backpressure
        emit_event
    fi
}

main "$@"
