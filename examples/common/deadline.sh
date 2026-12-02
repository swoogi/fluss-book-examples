#!/usr/bin/env bash

# Run only this command's process group under a wall-clock deadline. No optional
# Perl/GNU timeout dependency and no unbounded fallback are permitted.
run_with_timeout() (
  seconds=$1
  shift
  if [[ ! "$seconds" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: timeout must be a positive integer in seconds" >&2
    exit 2
  fi
  command_pid='' watchdog_pid='' status=0 command_finished=no
  deadline_dir=$(mktemp -d "${TMPDIR:-/tmp}/fluss-deadline.XXXXXX") || exit 1
  cleanup_deadline() {
    if [[ -n "$watchdog_pid" ]]; then
      kill -KILL -- "-$watchdog_pid" 2>/dev/null || true
      kill -KILL "$watchdog_pid" 2>/dev/null || true
      wait "$watchdog_pid" 2>/dev/null || true
    fi
    if [[ -n "$command_pid" ]]; then
      kill -KILL -- "-$command_pid" 2>/dev/null || true
      if [[ "$command_finished" != yes ]]; then
        kill -KILL "$command_pid" 2>/dev/null || true
      fi
      wait "$command_pid" 2>/dev/null || true
    fi
    if [[ -n "${deadline_dir:-}" && -d "$deadline_dir" ]]; then
      rm -f "$deadline_dir/expired" "$deadline_dir/watchdog-ready"
      rmdir "$deadline_dir"
    fi
  }
  trap cleanup_deadline EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  # Monitor mode assigns a separate process group to each owned child job.
  set -m
  # These jobs are non-interactive. Reading a controlling terminal from this
  # background group raises SIGTTIN. Preserve piped/file input, never a TTY.
  if [[ -t 0 ]]; then
    "$@" </dev/null &
  else
    "$@" <&0 &
  fi
  command_pid=$!
  (
    # Do not let sleep create its own job-control group and keep a pipeline open.
    set +m
    trap - EXIT INT TERM
    : >"$deadline_dir/watchdog-ready"
    sleep "$seconds"
    : >"$deadline_dir/expired"
    kill -TERM -- "-$command_pid" 2>/dev/null || true
    kill -TERM "$command_pid" 2>/dev/null || true
    sleep 1
    kill -KILL -- "-$command_pid" 2>/dev/null || true
    kill -KILL "$command_pid" 2>/dev/null || true
  ) </dev/null >/dev/null 2>&1 &
  watchdog_pid=$!
  set +m
  # On Bash 3.2 a fast command can finish before the watchdog child joins its
  # group. Do not tear that group down while its startup is still in progress.
  while [[ ! -f "$deadline_dir/watchdog-ready" ]]; do
    kill -0 "$watchdog_pid" 2>/dev/null || break
    sleep 0.01
  done
  wait "$command_pid" || status=$?
  command_finished=yes
  if [[ -f "$deadline_dir/expired" ]]; then
    echo "ERROR: command exceeded ${seconds}s deadline: $1" >&2
    exit 124
  fi
  exit "$status"
)

# Bound an entire polling script, including slow Docker/HTTP calls and sleeps.
# Re-enter once so its normal arguments, output and exit status remain intact.
enforce_script_deadline() {
  local seconds=$1 script=$2
  shift 2
  [[ "${FLUSS_DEADLINE_SCRIPT:-}" == "$script" ]] && return 0
  local result=0
  run_with_timeout "$seconds" env FLUSS_DEADLINE_SCRIPT="$script" \
    bash "$script" "$@" || result=$?
  if [[ "$result" == 124 ]]; then
    echo "ERROR: ${script##*/} did not complete within ${seconds}s" >&2
  fi
  exit "$result"
}
