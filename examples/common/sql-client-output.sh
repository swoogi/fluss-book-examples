#!/usr/bin/env bash

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo "ERROR: source this SQL Client output library from an example runner" >&2
  exit 1
fi

show_sql_input() {
  local sql_path=$1
  local display_path=$2
  if [[ ! "${SQL_CLIENT_TIMEOUT_SECONDS:-120}" =~ ^[1-9][0-9]*$ ]]; then
    echo 'ERROR: SQL_CLIENT_TIMEOUT_SECONDS must be a positive integer' >&2
    return 2
  fi

  printf '[SQL INPUT] %s\n' "$display_path"
  awk '
    /^[[:space:]]*--[[:space:]]*(tag|end)::[a-z0-9-]+\[\][[:space:]]*$/ {
      next
    }
    /^[[:space:]]*--[[:space:]]*Status:/ { next }
    { print "│ " $0 }
  ' "$sql_path"
  printf '\n[RESULT]\n'
}

format_sql_client_output() {
  awk '
    function diagnostic_header() {
      if (!diagnostic_started) {
        print ""
        print "[DIAGNOSTIC]"
        diagnostic_started = 1
      }
    }

    {
      gsub(/\033\[[0-9;]*m/, "", $0)
      sub(/\r$/, "", $0)
    }

    /^$/ { next }
    /^[[:space:]]*Container .* (Creating|Created)[[:space:]]*$/ { next }
    /^SLF4J: (Failed to load class|Defaulting to no-operation|See .*StaticLoggerBinder)/ {
      next
    }
    /^WARNING: Unknown module: jdk\.compiler specified to --add-exports$/ { next }
    /^[A-Z][a-z][a-z] [ 0-9][0-9], [0-9][0-9][0-9][0-9] .* org\.jline\.utils\.Log logr$/ {
      next
    }
    /^WARNING: Unable to create a system terminal, creating a dumb terminal/ { next }
    /^WARNING: Running as root user is not recommended\./ { next }
    /^\[INFO\] Executing SQL from file\.$/ { next }
    /^Command history file path:/ { next }
    /^Shutting down the session\.\.\.$/ { next }
    /^done\.$/ { next }

    # Empty batch results have no table header. The terminal may append the
    # result to the prompt or to the echoed last line of a multiline SELECT.
    /^(Flink SQL> |> |Empty set)/ && match($0, /Empty set( \([^)]+\))?$/) {
      print substr($0, RSTART)
      next
    }

    /^Flink SQL> / {
      value = substr($0, length("Flink SQL> ") + 1)
      if (value ~ /^\+[-+]+\+$/ || value ~ /^\|/) {
        in_table = 1
        print value
      } else if (value ~ /^\[(ERROR|FATAL)\]/) {
        failed = 1
        diagnostic_header()
        print value
      }
      next
    }

    in_table {
      print
      if ($0 ~ /^[0-9]+ rows? in set( \([^)]+\))?$/) {
        in_table = 0
      }
      next
    }

    /^> -- (tag|end)::[a-z0-9-]+\[\]/ {
      sub(/^> -- (tag|end)::[a-z0-9-]+\[\]/, "")
      if ($0 ~ /^\+[-+]+\+$/) {
        in_table = 1
        print
      }
      next
    }

    /^> / {
      if (match($0, /\[(ERROR|FATAL)\]/)) {
        failed = 1
        diagnostic_header()
        print substr($0, RSTART)
      }
      next
    }

    /^\+[-+]+\+$/ || /^\|/ {
      in_table = 1
      print
      next
    }

    /^\[(ERROR|FATAL)\]/ || /Exception(:| in thread)/ {
      failed = 1
      diagnostic_header()
      print
      next
    }

    {
      diagnostic_header()
      print
    }
    END { if (failed) exit 1 }
  '
}

show_sql_complete() {
  local display_path=$1
  printf '\n[DONE] SQL file executed: %s\n' "$display_path"
}
