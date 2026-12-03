#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
case $# in
  1) exec python3 "$example_dir/probe.py" read --evidence "$1" ;;
  2) exec python3 "$example_dir/probe.py" read --evidence "$1" --baseline "$2" ;;
  *) echo 'Usage: verify-read.sh /absolute/read-directory [/absolute/healthy-directory]' >&2
     exit 2 ;;
esac
