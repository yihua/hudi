#!/usr/bin/env bash
# In-job paired A/B of Maven build commands on one runner (experiment branches only).
# Usage: ab.sh <order>   e.g. ab.sh "W A B C A B C"   (W = warm-up run of variant A, not scored)
# Each variant X is the env var V_X holding a full shell command. Results: ab-results.tsv + step summary.
set -u
out="$GITHUB_WORKSPACE/ab-out"; mkdir -p "$out"
res="$out/ab-results.tsv"
echo "nproc=$(nproc) mem=$(free -g | awk '/Mem:/{print $2}')G maven=$(mvn -v | head -1)" | tee "$out/env.txt"
stamp() { perl -MTime::HiRes=time -MPOSIX=strftime -ne 'BEGIN{$|=1} $t=time; printf "%s.%06dZ %s", strftime("%Y-%m-%dT%H:%M:%S",gmtime($t)), ($t-int($t))*1e6, $_'; }
i=0; failed=0
for v in $1; do
  i=$((i+1)); name=$v; [ "$v" = W ] && name=A
  var="V_$name"; cmd="${!var}"
  echo "::group::[$i] variant $v: $cmd"
  sudo chown -R "$(id -u):$(id -g)" "$GITHUB_WORKSPACE" 2>/dev/null || true
  s=$(date +%s.%N)
  bash -c "$cmd" 2>&1 | stamp > "$out/run-$i-$v.log"; rc=${PIPESTATUS[0]}
  e=$(date +%s.%N)
  secs=$(echo "$e - $s" | bc)
  tail -n 5 "$out/run-$i-$v.log"
  echo "::endgroup::"
  printf '%s\t%s\t%.1f\t%s\n' "$i" "$v" "$secs" "$rc" | tee -a "$res"
  [ "$rc" != 0 ] && failed=1
done
{ echo '| # | variant | seconds | rc |'; echo '|---|---|---|---|'; awk -F'\t' '{printf "| %s | %s | %s | %s |\n",$1,$2,$3,$4}' "$res"; echo; for x in $(cut -f2 "$res" | sort -u); do v="V_$x"; [ "$x" = W ] || echo "- **$x**: \`${!v}\`"; done; } >> "$GITHUB_STEP_SUMMARY"
exit $failed
