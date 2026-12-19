#!/usr/bin/env bash
# Experiment: run the given mvn command with async-profiler (CPU samples, JFR, one file per JVM and
# per 5-minute slice) attached to every JVM, plus process accounting, vmstat and /usr/bin/time, so
# the CPU of the surefire forks and of the processes they spawn can be told apart.
# Usage: ftaprof.sh mvn test ...   (writes everything to $RUNNER_TEMP/prof)
set -uo pipefail
P=$RUNNER_TEMP/prof
AP=$RUNNER_TEMP/async-profiler-4.6-linux-x64
mkdir -p "$P"
curl -sSL https://github.com/async-profiler/async-profiler/releases/download/v4.6/async-profiler-4.6-linux-x64.tar.gz | tar xz -C "$RUNNER_TEMP"
ls -la "$AP/lib"
sudo sysctl -w kernel.perf_event_paranoid=1 kernel.kptr_restrict=0
{ nproc; lscpu; free -m; java -version 2>&1; } > "$P/machine.txt"
timeout 180 sudo apt-get update -qq > /dev/null 2>&1
timeout 180 sudo apt-get install -y -qq acct time > "$P/apt.log" 2>&1
sudo mkdir -p /var/log/account && sudo touch /var/log/account/pacct && sudo accton /var/log/account/pacct
echo "accton rc=$?"

grep -E '^(cpu |processes)' /proc/stat > "$P/proc-stat-before.txt"
date +%s > "$P/t-start.txt"
vmstat -t -w 5 > "$P/vmstat.txt" &
VM=$!

T=(); [ -x /usr/bin/time ] && T=(/usr/bin/time -v -o "$P/time.txt")
JDK_JAVA_OPTIONS="-agentpath:$AP/lib/libasyncProfiler.so=start,event=cpu,interval=10ms,loop=5m,file=$P/ap-%p-%t.jfr" \
  "${T[@]}" "$@"
rc=$?

date +%s > "$P/t-end.txt"
grep -E '^(cpu |processes)' /proc/stat > "$P/proc-stat-after.txt"
kill $VM
sudo accton off
sudo sa -a -l /var/log/account/pacct > "$P/sa-by-command.txt" 2>&1
sudo sa -a -c /var/log/account/pacct > "$P/sa-by-command-pct.txt" 2>&1
sudo lastcomm -f /var/log/account/pacct 2>/dev/null | awk '{print $1}' | sort | uniq -c | sort -rn | head -60 > "$P/lastcomm-counts.txt"
sudo chmod -R a+r "$P"
cat "$P/time.txt"
head -40 "$P/sa-by-command.txt"
cat "$P/proc-stat-before.txt" "$P/proc-stat-after.txt"
ls -la "$P" | head -80
exit $rc
