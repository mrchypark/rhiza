#!/bin/sh
set -eu
# Only sample processes expected to survive the entire run.
[ "$#" = 6 ] || [ "$#" = 5 ] || exit 2
output=$1 stop=$2 phase_file=$3
shift 3
proc_root=${RHIZA_RSS_PROC_ROOT:-/proc}
for pid in "$@"; do case "$pid" in ''|*[!0-9]*|0) exit 2 ;; esac; done
[ "$1" != "$2" ] && [ "$1" != "${3:-}" ] && [ "$2" != "${3:-}" ] || exit 2
ticks=$(getconf CLK_TCK)
case "$ticks" in ''|*[!0-9]*|0) exit 2 ;; esac
stat_files='' status_files=''
for pid in "$@"; do
  stat_files="$stat_files $pid/stat"
  status_files="$status_files $pid/status"
done
pids=$(IFS=,; printf '%s' "$*")
process_stats() {
  # Field 2 (comm) can contain spaces and parentheses. Fields 14,15,22
  # become 12,13,20 after removing pid and comm. Exclude child CPU.
  awk -v expected="$pids" '
    BEGIN { count=split(expected,p,",") }
    {
      if ($1 != p[NR]) exit 1
      sub(/^.*\) /, "")
      if ($20 !~ /^[0-9]+$/ || $12 !~ /^[0-9]+$/ || $13 !~ /^[0-9]+$/) exit 1
      starts=starts sep "\"" $20 "\""
      cpu=cpu sep sprintf("%.0f", $12+$13)
      sep=","
    }
    END { if (NR != count) exit 1; print starts ":" cpu }
  ' $stat_files
}
# File list entries contain only validated decimal PIDs and literal suffixes.
stats=$(cd "$proc_root" && process_stats)
starts=${stats%:*}
while [ ! -f "$stop" ]; do
  phase=$(cat "$phase_file")
  case "$phase" in workload|verification-and-drain|linearizable-read|linearizable-read-8) ;; *) exit 2 ;; esac
  timestamp=$(date +%s%N)
  case "$timestamp" in ''|*[!0-9]*) exit 2 ;; esac
  stats=$(cd "$proc_root" && process_stats)
  [ "${stats%:*}" = "$starts" ] || exit 1
  values=$(cd "$proc_root" && awk -v expected="$pids" '
    BEGIN { count=split(expected, pids, ",") }
    FNR == 1 { node++ }
    /^Pid:/ { if ($2 != pids[node]) bad=1; seen[node]=1 }
    /^VmRSS:/ { if ($2 !~ /^[0-9]+$/ || $3 != "kB" || node in rss) bad=1; rss[node]=$2 * 1024 }
    /^VmHWM:/ { if ($2 !~ /^[0-9]+$/ || $3 != "kB" || node in hwm) bad=1; hwm[node]=$2 * 1024 }
    /^Rss(Anon|File|Shmem):/ {
      if ($2 !~ /^[0-9]+$/ || $3 != "kB" || (node,$1) in part) bad=1
      part[node,$1]=$2 * 1024
    }
    END {
      if (bad || node != count) exit 1
      for (i=1; i<=count; i++) {
        if (!seen[i] || !(i in rss) || !(i in hwm) || rss[i] <= 0 || hwm[i] < rss[i]) exit 1
        if (!((i,"RssAnon:") in part) || !((i,"RssFile:") in part) || !((i,"RssShmem:") in part)) exit 1
        a=a sep sprintf("%.0f",part[i,"RssAnon:"])
        f=f sep sprintf("%.0f",part[i,"RssFile:"])
        s=s sep sprintf("%.0f",part[i,"RssShmem:"])
        r=r sep sprintf("%.0f",rss[i]); h=h sep sprintf("%.0f",hwm[i]); sep=","
      }
      printf "\"rss_bytes\":[%s],\"lifetime_hwm_bytes\":[%s]",r,h
      printf ",\"rss_anon_bytes\":[%s],\"rss_file_bytes\":[%s],\"rss_shmem_bytes\":[%s]",a,f,s
    }
  ' $status_files)
  after=$(cd "$proc_root" && process_stats)
  [ "${after%:*}" = "$starts" ] || exit 1
  finished=$(date +%s%N)
  case "$finished" in ''|*[!0-9]*) exit 2 ;; esac
  printf '{"cycle_started_ns":"%s","cycle_finished_ns":"%s","phase":"%s","pids":[%s],"start_time_ticks":[%s],"cpu_ticks":[%s],"ticks_per_second":%s,%s}\n' "$timestamp" "$finished" "$phase" "$pids" "$starts" "${stats#*:}" "$ticks" "$values" >> "$output"
  sleep 0.1
done
