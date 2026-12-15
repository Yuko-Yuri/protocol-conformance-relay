```bash
#!/usr/bin/env bash
# polar.sh
#
# PagedAttention KV-Cache Block Desync on Prefix-Aware Chunked Preemption
#
# This script provides a diagnostic and remediation utility for detecting and
# resolving KV-cache block desynchronization issues that arise during
# prefix-aware chunked preemption in vLLM-style PagedAttention schedulers.
#
# Usage:
#   ./polar.sh <mode> [options]
#
# Modes:
#   validate   - Validate KV-cache block allocation state
#   reconcile  - Reconcile desynchronized blocks
#   report     - Generate a desync report
#
# Options:
#   --blocks <file>    Path to block allocation state file (JSON)
#   --prefix <file>    Path to prefix tree state file (JSON)
#   --output <file>    Output file for reports (default: stdout)
#   --verbose          Enable verbose logging
#   --strict           Fail on any desync detection
#
# Exit codes:
#   0 - Success, no desync detected
#   1 - Desync detected (in strict mode) or validation failed
#   2 - Invalid input or usage error

set -euo pipefail

VERSION="1.0.0"
SCRIPT_NAME="$(basename "$0")"

# Default configuration
BLOCKS_FILE=""
PREFIX_FILE=""
OUTPUT_FILE=""
VERBOSE=false
STRICT=false
MODE=""

log_info() {
    if [[ "$VERBOSE" == true ]]; then
        echo "[INFO] $*" >&2
    fi
}

log_warn() {
    echo "[WARN] $*" >&2
}

log_error() {
    echo "[ERROR] $*" >&2
}

usage() {
    cat <<EOF
Usage: ${SCRIPT_NAME} <mode> [options]

PagedAttention KV-Cache Block Desync Diagnostic and Remediation Tool

Modes:
  validate    Validate KV-cache block allocation state
  reconcile   Reconcile desynchronized blocks
  report      Generate a desync report

Options:
  --blocks <file>    Path to block allocation state file (JSON)
  --prefix <file>    Path to prefix tree state file (JSON)
  --output <file>    Output file for reports (default: stdout)
  --verbose          Enable verbose logging
  --strict           Fail on any desync detection
  --help             Show this help message
  --version          Show version information

Examples:
  ${SCRIPT_NAME} validate --blocks blocks.json --prefix prefix.json
  ${SCRIPT_NAME} reconcile --blocks blocks.json --prefix prefix.json --strict
  ${SCRIPT_NAME} report --blocks blocks.json --prefix prefix.json --output report.json
EOF
}

parse_args() {
    if [[ $# -eq 0 ]]; then
        usage
        exit 2
    fi

    MODE="$1"
    shift

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --blocks)
                if [[ $# -lt 2 ]]; then
                    log_error "--blocks requires an argument"
                    exit 2
                fi
                BLOCKS_FILE="$2"
                shift 2
                ;;
            --prefix)
                if [[ $# -lt 2 ]]; then
                    log_error "--prefix requires an argument"
                    exit 2
                fi
                PREFIX_FILE="$2"
                shift 2
                ;;
            --output)
                if [[ $# -lt 2 ]]; then
                    log_error "--output requires an argument"
                    exit 2
                fi
                OUTPUT_FILE="$2"
                shift 2
                ;;
            --verbose)
                VERBOSE=true
                shift
                ;;
            --strict)
                STRICT=true
                shift
                ;;
            --help|-h)
                usage
                exit 0
                ;;
            --version)
                echo "${SCRIPT_NAME} v${VERSION}"
                exit 0
                ;;
            *)
                log_error "Unknown option: $1"
                usage
                exit 2
                ;;
        esac
    done

    # Validate mode
    if [[ -z "$MODE" ]]; then
        log_error "No mode specified"
        usage
        exit 2
    fi

    case "$MODE" in
        validate|reconcile|report)
            ;;
        *)
            log_error "Invalid mode: ${MODE}"
            usage
            exit 2
            ;;
    esac

    # Validate required files
    if [[ -z "$BLOCKS_FILE" ]]; then
        log_error "--blocks is required"
        exit 2
    fi

    if [[ ! -f "$BLOCKS_FILE" ]]; then
        log_error "Blocks file not found: ${BLOCKS_FILE}"
        exit 2
    fi

    if [[ -n "$PREFIX_FILE" && ! -f "$PREFIX_FILE" ]]; then
        log_error "Prefix file not found: ${PREFIX_FILE}"
        exit 2
    fi
}

# Validate JSON file using python3
validate_json() {
    local file="$1"
    if ! command -v python3 &>/dev/null; then
        log_error "python3 is required for JSON validation"
        return 1
    fi

    if ! python3 -c "import json, sys; json.load(open(sys.argv[1]))" "$file" 2>/dev/null; then
        log_error "Invalid JSON in file: ${file}"
        return 1
    fi
    return 0
}

# Load and validate blocks file
load_blocks() {
    if ! validate_json "$BLOCKS_FILE"; then
        return 1
    fi
    log_info "Loaded blocks file: ${BLOCKS_FILE}"
    return 0
}

# Load and validate prefix file
load_prefix() {
    if [[ -z "$PREFIX_FILE" ]]; then
        log_info "No prefix file specified, skipping prefix validation"
        return 0
    fi

    if ! validate_json "$PREFIX_FILE"; then
        return 1
    fi
    log_info "Loaded prefix file: ${PREFIX_FILE}"
    return 0
}

# Perform validation of KV-cache block state
do_validate() {
    log_info "Starting validation mode"

    if ! load_blocks; then
        return 1
    fi

    if ! load_prefix; then
        return 1
    fi

    # Use python3 for complex JSON processing
    local result
    result=$(python3 <<'PYTHON_EOF'
import json
import sys

def load_json(path):
    with open(path, 'r') as f:
        return json.load(f)

def validate_blocks(blocks_data, prefix_data=None):
    """Validate KV-cache block allocation state for desync issues."""
    errors = []
    warnings = []

    # Check required fields
    if 'blocks' not in blocks_data:
        errors.append("Missing 'blocks' field in blocks data")
        return errors, warnings

    blocks = blocks_data['blocks']
    if not isinstance(blocks, dict):
        errors.append("'blocks' field must be a dictionary")
        return errors, warnings

    # Track block references
    block_refs = {}
    for block_id, block_info in blocks.items():
        if not isinstance(block_info, dict):
            errors.append(f"Block {block_id} must be a dictionary")
            continue

        # Check required block fields
        if 'ref_count' not in block_info:
            errors.append(f"Block {block_id} missing 'ref_count' field")
            continue

        if 'allocated' not in block_info:
            errors.append(f"Block {block_id} missing 'allocated' field")
            continue

        ref_count = block_info.get('ref_count', 0)
        allocated = block_info.get('allocated', False)

        # Validate ref_count consistency
        if ref_count < 0:
            errors.append(f"Block {block_id} has negative ref_count: {ref_count}")

        if allocated and ref_count == 0:
            warnings.append(f"Block {block_id} is allocated but has ref_count 0")

        if not allocated and ref_count > 0:
            errors.append(f"Block {block_id} is not allocated but has ref_count {ref_count}")

        # Track references
        if 'referenced_by' in block_info:
            refs = block_info['referenced_by']
            if isinstance(refs, list):
                for ref in refs:
                    if ref not in block_refs:
                        block_refs[ref] = []
                    block_refs[ref].append(block_id)

    # Check for orphaned blocks (allocated but not referenced)
    if prefix_data and 'prefix_tree' in prefix_data:
        prefix_tree = prefix_data['prefix_tree']
        referenced_blocks = set()

        def collect_referenced_blocks(node):
            if isinstance(node, dict):
                if 'block_id' in node:
                    referenced_blocks.add(node['block_id'])
                for child in node.get('children', []):
                    collect_referenced_blocks(child)
            elif isinstance(node, list):
                for item in node:
                    collect_referenced_blocks(item)

        collect_referenced_blocks(prefix_tree)

        for block_id, block_info in blocks.items():
            if block_info.get('allocated', False) and block_id not in referenced_blocks:
                warnings.append(f"Block {block_id} is allocated but not referenced in prefix tree")

    return errors, warnings

def main():
    blocks_path = sys.argv[1]
    prefix_path = sys.argv[2] if len(sys.argv) > 2 and sys.argv[2] else None

    blocks_data = load_json(blocks_path)
    prefix_data = load_json(prefix_path) if prefix_path else None

    errors, warnings = validate_blocks(blocks_data, prefix_data)

    result = {
        'valid': len(errors) == 0,
        'errors': errors,
        'warnings': warnings,
        'block_count': len(blocks_data.get('blocks', {}))
    }

    print(json.dumps(result, indent=2))

if __name__ == '__main__':
    main()
PYTHON_EOF
        "$BLOCKS_FILE"
        "${PREFIX_FILE:-/dev/null}"
    )

    if [[ $? -ne 0 ]]; then
        log_error "Validation failed"
        return 1
    fi

    # Output results
    if [[ -n "$OUTPUT_FILE" ]]; then
        echo "$result" > "$OUTPUT_FILE"
        log_info "Validation results written to: ${OUTPUT_FILE}"
    else
        echo "$result"
    fi

    # Check for errors
    local has_errors
    has_errors=$(echo "$result" | python3 -c "import json,sys; d=json.load(sys.stdin); print('true' if d['errors'] else 'false')")

    if [[ "$has_errors" == "true" ]]; then
        log_error "Validation found errors"
        if [[ "$STRICT" == true ]]; then
            return 1
        fi
    fi

    return 0
}

# Perform reconciliation of desynchronized blocks
do_reconcile() {
    log_info "Starting reconciliation mode"

    if ! load_blocks; then
        return 1
    fi

    if ! load_prefix; then
        return 1
    fi

    # Use python3 for complex reconciliation logic
    local result
    result=$(python3 <<'PYTHON_EOF'
import json
import sys
import copy

def load_json(path):
    with open(path, 'r') as f:
        return json.load(f)

def save_json(data, path):
    with open(path, 'w') as f:
        json.dump(data, f, indent=2)

def reconcile_blocks(blocks_data, prefix_data=None):
    """Reconcile desynchronized KV-cache blocks."""
    blocks = copy.deepcopy(blocks_data.get('blocks', {}))
    actions = []
    errors = []

    if prefix_data and 'prefix_tree' in prefix_data:
        prefix_tree = prefix_data['prefix_tree']

        # Collect all blocks referenced in prefix tree
        referenced_blocks = set()

        def collect_referenced_blocks(node):
            if isinstance(node, dict):
                if 'block_id' in node:
                    referenced_blocks.add(node['block_id'])
                for child in node.get('children', []):
                    collect_referenced_blocks(child)
            elif isinstance(node, list):
                for item in node:
                    collect_referenced_blocks(item)

        collect_referenced_blocks(prefix_tree)

        # Reconcile each block
        for block_id, block_info in blocks.items():
            allocated = block_info.get('allocated', False)
            ref_count = block_info.get('ref_count', 0)
            is_referenced = block_id in referenced_blocks

            # Case 1: Allocated but not referenced and ref_count is 0
            # This indicates a desync - block should be freed
            if allocated and not is_referenced and ref_count == 0:
                block_info['allocated'] = False
                block_info['ref_count'] = 0
                actions.append({
                    'action': 'free_block',
                    'block_id': block_id,
                    'reason': 'Allocated but unreferenced with zero ref_count'
                })

            # Case 2: Not allocated but has positive ref_count
            # This indicates a desync - block should be marked allocated
            if not allocated and ref_count > 0:
                block_info['allocated'] = True
                actions.append({
                    'action': 'mark_allocated',
                    'block_id': block_id,
                    'reason': 'Not allocated but has positive ref_count'
                })

            # Case 3: Allocated and referenced - verify ref_count consistency
            if allocated and is_referenced:
                # Count actual references from prefix tree
                actual_refs = 0

                def count_refs(node, target_block_id):
                    nonlocal actual_refs
                    if isinstance(node, dict):
                        if node.get('block_id') == target_block_id:
                            actual_refs += 1
                        for child in node.get('children', []):
                            count_refs(child, target_block_id)
                    elif isinstance(node, list):
                        for item in node:
                            count_refs(item, target_block_id)

                count_refs(prefix_tree, block_id)

                if actual_refs != ref_count:
                    block_info['ref_count'] = actual_refs
                    actions.append({
                        'action': 'update_ref_count',
                        'block_id': block_id,
                        'old_ref_count': ref_count,
                        'new_ref_count': actual_refs,
                        'reason': 'Ref_count mismatch with prefix tree'
                    })

    # Also handle blocks without prefix tree context
    for block_id, block_info in blocks.items():
        allocated = block_info.get('allocated', False)
        ref_count = block_info.get('ref_count', 0)

        # Negative ref_count is always invalid
        if ref_count < 0:
            block_info['ref_count'] = 0
            actions.append({
                'action': 'reset_ref_count',
                'block_id': block_id,
                'old_ref_count': ref_count,
                'new_ref_count': 0,
                'reason': 'Negative ref_count detected'
            })

    return blocks, actions, errors

def main():
    blocks_path = sys.argv[1]
    prefix_path = sys.argv[2] if len(sys.argv) > 2 and sys.argv[2] else None
    output_path = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] else None

    blocks_data = load_json(blocks_path)
    prefix_data = load_json(prefix_path) if prefix_path else None

    reconciled_blocks, actions, errors = reconcile_blocks(blocks_data, prefix_data)

    result = {
        'reconciled': True,
        'actions': actions,
        'errors': errors,
        'block_count': len(reconciled_blocks),
        'actions_count': len(actions)
    }

    # Save reconciled blocks if output specified
    if output_path:
        save_json({'blocks': reconciled_blocks}, output_path)

    print(json.dumps(result, indent=2))

if __name__ == '__main__':
    main()
PYTHON_EOF
        "$BLOCKS_FILE"
        "${PREFIX_FILE:-/dev/null}"
        "${OUTPUT_FILE:-/dev/null}"
    )

    if [[ $? -ne 0 ]]; then
        log_error "Reconciliation failed"
        return 1
    fi

    # Output results
    if [[ -n "$OUTPUT_FILE" && "$OUTPUT_FILE" != "/dev/null" ]]; then
        echo "$result" > "${OUTPUT_FILE}.report.json"
        log_info "Reconciliation report written to: ${OUTPUT_FILE}.report.json"
    else
        echo "$result"
    fi

    # Check for errors
    local has_errors
    has_errors=$(echo "$result" | python3 -c "import json,sys; d=json.load(sys.stdin); print('true' if d['errors'] else 'false')")

    if [[ "$has_errors" == "true" ]]; then
        log_error "Reconciliation found errors"
        if [[ "$STRICT" == true ]]; then
            return 1
        fi
    fi

    return 0
}

# Generate a desync report
do_report() {
    log_info "Starting report mode"

    if ! load_blocks; then
        return 1
    fi

    if ! load_prefix; then
        return 1
    fi

    # Use python3 for complex report generation
    local result
    result=$(python3 <<'PYTHON_EOF'
import json
import sys
from datetime import datetime, timezone

def load_json(path):
    with open(path, 'r') as f:
        return json.load(f)

def generate_report(blocks_data, prefix_data=None):
    """Generate a comprehensive desync report."""
    blocks = blocks_data.get('blocks', {})
    report = {
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'total_blocks': len(blocks),
        'allocated_blocks': 0,
        'free_blocks': 0,
        'desync_issues': [],
        'summary': {}
    }

    # Count allocated and free blocks
    for block_id, block_info in blocks.items():
