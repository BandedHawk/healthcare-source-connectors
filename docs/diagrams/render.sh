#!/usr/bin/env bash
# Renders the runbook's diagrams (DATA-FAULT-RUNBOOK.md §3) from their sources, beside them: run after editing
# either source, and commit the SVGs with it. Needs Graphviz (dot) and Python 3.
set -euo pipefail
cd "$(dirname "$0")"
dot -Tsvg debug-flow-overview.dot -o debug-flow-overview.svg
python3 -I debug-flow-roles.py
