#!/usr/bin/env bash
# polar.sh
#
# Streaming MCP SSE Chunk Boundary Reassembly with Backpressure Backoff
#
# This script implements a robust SSE (Server-Sent Events) stream processor
# that handles chunk boundary reassembly for MCP (Model Context Protocol)
# streams. It includes backpressure management with exponential backoff
# when the internal buffer exceeds capacity.
#
# Usage:
#   ./polar.sh <input_file> [output_file]
#
# If output_file is not specified, results are written to stdout.

set -euo pipefail

# Configuration
readonly BUFFER_CAPACITY=65536
readonly MAX_BACKOFF_MS=30000
readonly INITIAL_BACKOFF_MS=100
readonly BACKOFF_MULTIPLIER=2
readonly MAX_RETRIES=10

# State
declare -i buffer_size=0
declare -i backoff_ms=${INITIAL_BACKOFF_MS}
declare -i retry_count=0
declare -i total_events=0
declare -i reassembled_chunks=0
declare -i backoff_events=0

# Temporary files for processing
readonly TMP_DIR=$(mktemp -d)
readonly BUFFER_FILE="${TMP_DIR}/buffer"
readonly OUTPUT_FILE="${TMP_DIR}/output"

trap 'cleanup' EXIT

cleanup() {
    rm -rf "${TMP_DIR}"
}

log() {
    local level="$1"
    shift
    echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] [${level}] $*" >&2
}

# Validate inputs
validate_inputs() {
    local input_file="$1"

    if [[ -z "${input_file}" ]]; then
        log "ERROR" "No input file specified"
        echo "Usage: $0 <input_file> [output_file]" >&2
        exit 1
    fi

    if [[ ! -f "${input_file}" ]]; then
        log "ERROR" "Input file '${input_file}' does not exist"
        exit 1
    fi

    if [[ ! -r "${input_file}" ]]; then
        log "ERROR" "Input file '${input_file}' is not readable"
        exit 1
    fi
}

# Initialize buffer
init_buffer() {
    : > "${BUFFER_FILE}"
    buffer_size=0
}

# Check if buffer needs backpressure
needs_backpressure() {
    local current_size
    current_size=$(wc -c < "${BUFFER_FILE}" | tr -d ' ')
    (( current_size >= BUFFER_CAPACITY ))
}

# Apply backoff with exponential backoff
apply_backoff() {
    local delay_ms=${backoff_ms}
    log "WARN" "Backpressure triggered. Waiting ${delay_ms}ms (retry ${retry_count}/${MAX_RETRIES})"
    
    # Convert ms to seconds for sleep
    local delay_s
    delay_s=$(awk "BEGIN {printf \"%.3f\", ${delay_ms}/1000}")
    sleep "${delay_s}"
    
    # Exponential backoff
    backoff_ms=$(( backoff_ms * BACKOFF_MULTIPLIER ))
    if (( backoff_ms > MAX_BACKOFF_MS )); then
        backoff_ms=${MAX_BACKOFF_MS}
    fi
    
    retry_count=$(( retry_count + 1 ))
    backoff_events=$(( backoff_events + 1 ))
    
    if (( retry_count >= MAX_RETRIES )); then
        log "ERROR" "Max retries exceeded. Aborting."
        exit 1
    fi
}

# Process a single SSE event
process_event() {
    local event_data="$1"
    
    # Parse SSE fields
    local event_type="message"
    local data=""
    local id=""
    local retry=""
    
    while IFS= read -r line; do
        if [[ "${line}" =~ ^event:[[:space:]]*(.*)$ ]]; then
            event_type="${BASH_REMATCH[1]}"
        elif [[ "${line}" =~ ^data:[[:space:]]*(.*)$ ]]; then
            if [[ -n "${data}" ]]; then
                data="${data}
${BASH_REMATCH[1]}"
            else
                data="${BASH_REMATCH[1]}"
            fi
        elif [[ "${line}" =~ ^id:[[:space:]]*(.*)$ ]]; then
            id="${BASH_REMATCH[1]}"
        elif [[ "${line}" =~ ^retry:[[:space:]]*(.*)$ ]]; then
            retry="${BASH_REMATCH[1]}"
        fi
    done <<< "${event_data}"
    
    # Emit the processed event
    {
        echo "event: ${event_type}"
        if [[ -n "${id}" ]]; then
            echo "id: ${id}"
        fi
        if [[ -n "${retry}" ]]; then
            echo "retry: ${retry}"
        fi
        # Emit data lines
        while IFS= read -r data_line; do
            echo "data: ${data_line}"
        done <<< "${data}"
        echo ""
    } >> "${OUTPUT_FILE}"
    
    total_events=$(( total_events + 1 ))
}

# Reassemble chunks that span boundaries
reassemble_chunks() {
    local incomplete_data=""
    
    while IFS= read -r line; do
        # Check for backpressure
        if needs_backpressure; then
            apply_backoff
            # After backoff, continue processing
        fi
        
        # Empty line indicates end of event
        if [[ -z "${line}" ]]; then
            if [[ -n "${incomplete_data}" ]]; then
                process_event "${incomplete_data}"
                incomplete_data=""
                reassembled_chunks=$(( reassembled_chunks + 1 ))
            fi
            continue
        fi
        
        # Accumulate data
        if [[ -n "${incomplete_data}" ]]; then
            incomplete_data="${incomplete_data}
${line}"
        else
            incomplete_data="${line}"
        fi
    done < "${BUFFER_FILE}"
    
    # Handle any remaining incomplete data
    if [[ -n "${incomplete_data}" ]]; then
        process_event "${incomplete_data}"
        reassembled_chunks=$(( reassembled_chunks + 1 ))
    fi
}

# Main processing function
main() {
    local input_file="$1"
    local output_dest="${2:-/dev/stdout}"
    
    validate_inputs "${input_file}"
    init_buffer
    
    log "INFO" "Starting SSE stream processing from '${input_file}'"
    log "INFO" "Buffer capacity: ${BUFFER_CAPACITY} bytes"
    log "INFO" "Max backoff: ${MAX_BACKOFF_MS}ms"
    
    # Copy input to buffer
    cp "${input_file}" "${BUFFER_FILE}"
    
    # Process and reassemble
    reassemble_chunks
    
    # Output results
    if [[ "${output_dest}" == "/dev/stdout" ]]; then
        cat "${OUTPUT_FILE}"
    else
        cp "${OUTPUT_FILE}" "${output_dest}"
        log "INFO" "Results written to '${output_dest}'"
    fi
    
    # Print statistics
    log "INFO" "Processing complete"
    log "INFO" "Total events: ${total_events}"
    log "INFO" "Reassembled chunks: ${reassembled_chunks}"
    log "INFO" "Backpressure events: ${backoff_events}"
    
    # Reset backoff state
    backoff_ms=${INITIAL_BACKOFF_MS}
    retry_count=0
}

# Entry point
main "$@"
