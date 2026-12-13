#!/bin/sh
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
sampler_pid=
cleanup() {
  touch "$scratch/stop"
  if [ -n "$sampler_pid" ]; then wait "$sampler_pid" || :; fi
  rm -r -- "$scratch"
}
trap cleanup EXIT HUP INT TERM
mkdir "$scratch/bin"
printf '#!/bin/sh\nprintf "1234567890123456789\\n"\n' > "$scratch/bin/date"
chmod +x "$scratch/bin/date"
export PATH="$scratch/bin:$PATH"
export RHIZA_RSS_PROC_ROOT="$scratch/proc"
for pid in 1 2 3; do
  mkdir -p "$scratch/proc/$pid"
  printf '%s (fake) S' "$pid" > "$scratch/proc/$pid/stat"
  n=1; while [ "$n" -le 18 ]; do printf ' 0' >> "$scratch/proc/$pid/stat"; n=$((n+1)); done
  printf ' 123\n' >> "$scratch/proc/$pid/stat"
  printf 'Pid: %s\nVmRSS: 10 kB\nVmHWM: 20 kB\nRssAnon: %s kB\nRssFile: %s kB\nRssShmem: 1 kB\n' "$pid" "$pid" "$((9-pid))" > "$scratch/proc/$pid/status"
done
printf 'workload\n' > "$scratch/phase"
sh "$here/sample-voter-rss.sh" "$scratch/samples" "$scratch/stop" "$scratch/phase" 1 2 3 &
sampler_pid=$!
for n in 1 2 3 4 5 6 7 8 9 10; do [ ! -s "$scratch/samples" ] || break; sleep 0.1; done
[ -s "$scratch/samples" ]
printf 'verification-and-drain\n' > "$scratch/phase.next"
mv "$scratch/phase.next" "$scratch/phase"
for n in 1 2 3 4 5 6 7 8 9 10; do grep -q 'verification-and-drain' "$scratch/samples" && break; sleep 0.1; done
touch "$scratch/stop"
wait "$sampler_pid"
sampler_pid=
jq -se 'all(.[]; .rss_bytes == [10240,10240,10240] and .lifetime_hwm_bytes == [20480,20480,20480] and .pids == [1,2,3] and .start_time_ticks == ["123","123","123"]) and ([.[].phase]|unique|length == 2)' "$scratch/samples" >/dev/null
rm "$scratch/stop"
# A fault sample tracks only the two designated survivors, preserving PID order.
printf 'linearizable-read-8\n' > "$scratch/phase"
awk '{$14=13; $15=8; print}' "$scratch/proc/3/stat" > "$scratch/stat.next"
mv "$scratch/stat.next" "$scratch/proc/3/stat"
sh "$here/sample-voter-rss.sh" "$scratch/survivors" "$scratch/stop" "$scratch/phase" 3 1 &
sampler_pid=$!
for n in 1 2 3 4 5 6 7 8 9 10; do [ ! -s "$scratch/survivors" ] || break; sleep 0.1; done
touch "$scratch/stop"
wait "$sampler_pid"
sampler_pid=
jq -se 'length>0 and all(.[]; .phase=="linearizable-read-8" and .pids==[3,1] and .cpu_ticks==[21,0] and .ticks_per_second>0 and .rss_bytes==[10240,10240] and .rss_anon_bytes==[3072,1024] and .rss_file_bytes==[6144,8192] and .rss_shmem_bytes==[1024,1024])' "$scratch/survivors" >/dev/null
rm "$scratch/stop"
for bad in duplicate-pid bad-unit bad-number missing-hwm wrong-pid missing-shmem changed-start; do
  printf 'Pid: 1\nVmRSS: 10 kB\nVmHWM: 20 kB\n' > "$scratch/proc/1/status"
  case "$bad" in
    duplicate-pid) args='1 1 3' ;;
    bad-unit) printf 'Pid: 1\nVmRSS: 10 MB\nVmHWM: 20 kB\n' > "$scratch/proc/1/status"; args='1 2 3' ;;
    bad-number) printf 'Pid: 1\nVmRSS: ten kB\nVmHWM: 20 kB\n' > "$scratch/proc/1/status"; args='1 2 3' ;;
    missing-hwm) printf 'Pid: 1\nVmRSS: 10 kB\n' > "$scratch/proc/1/status"; args='1 2 3' ;;
    wrong-pid) printf 'Pid: 7\nVmRSS: 10 kB\nVmHWM: 20 kB\n' > "$scratch/proc/1/status"; args='1 2 3' ;;
    changed-start) args='1 2 3' ;;
    missing-shmem) args='1 2 3' ;;
  esac
  printf 'RssAnon: 7 kB\nRssFile: 3 kB\n' >> "$scratch/proc/1/status"
  if [ "$bad" != missing-shmem ]; then printf 'RssShmem: 0 kB\n' >> "$scratch/proc/1/status"; fi
  if [ "$bad" = changed-start ]; then
    sh "$here/sample-voter-rss.sh" "$scratch/$bad" "$scratch/stop" "$scratch/phase" 1 2 3 &
    sampler_pid=$!
    for n in 1 2 3 4 5 6 7 8 9 10; do [ ! -s "$scratch/$bad" ] || break; sleep 0.1; done
    sed 's/ 123$/ 124/' "$scratch/proc/1/stat" > "$scratch/stat.next"
    mv "$scratch/stat.next" "$scratch/proc/1/stat"
    test_exit=0; wait "$sampler_pid" || test_exit=$?; sampler_pid=
    [ "$test_exit" != 0 ]
  else
    # Fixture arguments are fixed integer literals above.
    test_exit=0; sh "$here/sample-voter-rss.sh" "$scratch/$bad" "$scratch/stop" "$scratch/phase" $args || test_exit=$?
    [ "$test_exit" != 0 ] && [ ! -s "$scratch/$bad" ]
  fi
done
