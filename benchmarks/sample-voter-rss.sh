#!/bin/sh
set -eu
# Linux process RSS only: sequential reads followed by a 100ms sleep.
[ "$#" = 6 ] || exit 2
output=$1 stop=$2 phase_file=$3
shift 3
proc_root=${RHIZA_RSS_PROC_ROOT:-/proc}
for pid in "$@"; do case "$pid" in ''|*[!0-9]*|0) exit 2 ;; esac; done
[ "$1" != "$2" ] && [ "$1" != "$3" ] && [ "$2" != "$3" ] || exit 2
start_time() {
  awk '{ sub(/^.*\) /, ""); if ($20 !~ /^[0-9]+$/) exit 1; print $20 }' "$proc_root/$1/stat"
}
start0=$(start_time "$1") start1=$(start_time "$2") start2=$(start_time "$3")
[ -n "$start0" ] && [ -n "$start1" ] && [ -n "$start2" ] || exit 1
while [ ! -f "$stop" ]; do
  phase=$(cat "$phase_file")
  case "$phase" in workload|verification-and-drain) ;; *) exit 2 ;; esac
  timestamp=$(date +%s%N)
  case "$timestamp" in ''|*[!0-9]*) exit 2 ;; esac
  [ "$(start_time "$1")" = "$start0" ] && [ "$(start_time "$2")" = "$start1" ] && [ "$(start_time "$3")" = "$start2" ] || exit 1
  values=$(awk -v expected="$1,$2,$3" '
    BEGIN { split(expected, pids, ",") }
    FNR == 1 { node++ }
    /^Pid:/ { if ($2 != pids[node]) bad=1; seen[node]=1 }
    /^VmRSS:/ { if ($2 !~ /^[0-9]+$/ || $3 != "kB" || node in rss) bad=1; rss[node]=$2 * 1024 }
    /^VmHWM:/ { if ($2 !~ /^[0-9]+$/ || $3 != "kB" || node in hwm) bad=1; hwm[node]=$2 * 1024 }
    END {
      if (bad || node != 3) exit 1
      for (i=1; i<=3; i++) if (!seen[i] || !(i in rss) || !(i in hwm) || rss[i] <= 0 || hwm[i] < rss[i]) exit 1
      printf "\"rss_bytes\":[%.0f,%.0f,%.0f],\"lifetime_hwm_bytes\":[%.0f,%.0f,%.0f]",rss[1],rss[2],rss[3],hwm[1],hwm[2],hwm[3]
    }
  ' "$proc_root/$1/status" "$proc_root/$2/status" "$proc_root/$3/status")
  [ "$(start_time "$1")" = "$start0" ] && [ "$(start_time "$2")" = "$start1" ] && [ "$(start_time "$3")" = "$start2" ] || exit 1
  finished=$(date +%s%N)
  case "$finished" in ''|*[!0-9]*) exit 2 ;; esac
  printf '{"cycle_started_ns":"%s","cycle_finished_ns":"%s","phase":"%s","pids":[%s,%s,%s],"start_time_ticks":["%s","%s","%s"],%s}\n' "$timestamp" "$finished" "$phase" "$1" "$2" "$3" "$start0" "$start1" "$start2" "$values" >> "$output"
  sleep 0.1
done
