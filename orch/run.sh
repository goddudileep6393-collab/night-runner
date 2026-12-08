#!/usr/bin/env bash
# run.sh (6 Dec 2026) - ONE GitHub run of the whole orchestrator (owner: "everything on GitHub, laptop can be off").
# restore working copy from R2 -> run lane.py + the 7 app loops (same commands as the laptop windows) + sync every 15 min
# -> after RUN_MIN minutes: stop loops, lane exits at round end, final snapshot, release lock, start the next run.
# Public repo: this log shows COUNTS ONLY; all program output goes to $MB_DATA/orchlogs and to R2 (s2work/orch/logs/).
set -u
O="$(cd "$(dirname "$0")" && pwd)"
export MB_DATA="${MB_DATA:-$HOME/mb}" PYTHONPATH="$O" PYTHONUTF8=1 PYTHONIOENCODING=utf-8 MB_ENV_FILE=/nonexistent
RUN_MIN="${RUN_MIN:-300}"; DRY="${ORCH_DRY:-0}"; T0=$(date +%s)
L="$MB_DATA/orchlogs"; mkdir -p "$L" "$MB_DATA/.journal"
AL="$MB_DATA/E/mb_builds/shorts_v1/ai_lane"; AP="$MB_DATA/E/mb_builds/eduorbex_reels_v2"
say() { echo "$(TZ=Asia/Kolkata date +%H:%M) $*"; }

if [ "$DRY" != "1" ]; then python "$O/orch_lock.py" take || { say "another orchestrator run is in charge - exiting"; exit 0; }; fi
python "$O/orch_io.py" restore > "$L/restore.log" 2>&1 || { say "restore FAILED"; python "$O/orch_lock.py" release; exit 1; }
say "restored: $(grep -c . "$L/restore.log") lines | $(tail -1 "$L/restore.log" | tr -cd '0-9 |a-z:' | cut -c1-60)"
rm -f "$AL/STOP" "$AL/STOP_NOW" "$AL/runner.lock" "$MB_DATA/.journal/STOP_LOOPS"

# lane.py, restarted if it dies (like lane_watchdog on the laptop)
( while [ ! -f "$MB_DATA/.journal/STOP_LOOPS" ]; do
    rm -f "$AL/runner.lock"; (cd "$AL" && python -u lane.py >> "$L/lane_console.log" 2>&1)
    rm -f "$AL/STOP_NOW"
    [ -f "$MB_DATA/.journal/STOP_LOOPS" ] || { echo "$(date) lane exited - restart in 30 s" >> "$L/lane_console.log"; sleep 30; }
  done ) &
LANE_PID=$!

# the 7 app loops = same commands and pauses as the laptop windows (restart_app_loops_1205.cmd etc.)
loop() { local name=$1 pause=$2; shift 2
  while [ ! -f "$MB_DATA/.journal/STOP_LOOPS" ]; do
    for c in "$@"; do (cd "$AP" && eval "python $c" >> "$L/${name}_loop_console.txt" 2>&1); done
    for i in $(seq 1 $((pause / 10))); do [ -f "$MB_DATA/.journal/STOP_LOOPS" ] && break; sleep 10; done
  done; }
loop lang4 600 "lang_queue.py check 500" "lang_queue.py send 500" &
loop mockq 900 "mock_queue.py check 200" "mock_queue.py send 200" &
loop review2 900 "reels_teach.py send 200" &
loop review 900 "reels_review.py send 200" &
loop final 600 "final_queue.py apply" "final_queue.py send 300" "final_queue.py mock" &
loop style 600 "style_queue.py apply" "style_queue.py send 2000" &
loop polish 600 "polish_queue.py apply" "polish_queue.py send 2500" &

# fleet_fix jobs (8 Dec 2026 owner: "move the senders to the GitHub orchestrator"): each fleet_fix/gh_jobs/<name>.cmd holds ONE
# python command (run from fleet_fix). Kept running (restarted if it dies), skipped once <name>.done exists (written on exit 0).
# Each job is its own process group (setsid): at stop it is ended by its saved PID only. Logs: $L/ghjob_<name>.log
GJ="$AP/fleet_fix/gh_jobs"
( while [ ! -f "$MB_DATA/.journal/STOP_LOOPS" ]; do
    for f in "$GJ"/*.cmd; do [ -e "$f" ] || continue; n=$(basename "$f" .cmd)
      [ -f "$GJ/$n.done" ] && continue
      p=$(cat "$L/ghjob_$n.pid" 2>/dev/null); [ -n "$p" ] && kill -0 "$p" 2>/dev/null && continue
      setsid bash -c 'exec 9>"$5"; flock -n 9 || exit 3; echo $$ > "$6"; cd "$1/fleet_fix" && python -u $(tr -d "\r" < "$2") >> "$3" 2>&1 && touch "$4"' _ "$AP" "$f" "$L/ghjob_$n.log" "$GJ/$n.done" "$L/ghjob_$n.lock" "$L/ghjob_$n.pid" &
      sleep 2; say "fleet job started: $n"   # PID written from inside the job; flock = never two copies of one job
    done
    for i in 1 2 3 4 5 6; do [ -f "$MB_DATA/.journal/STOP_LOOPS" ] && break; sleep 10; done
  done ) &

# heartbeat (health check reads it) + sync to R2 every 15 min + logs to R2
( n=0; while [ ! -f "$MB_DATA/.journal/STOP_LOOPS" ]; do
    python "$O/orch_beat.py" >> "$L/beat.log" 2>&1
    python "$O/orch_io.py" codepull >> "$L/code.log" 2>&1; tail -1 "$L/code.log" 2>/dev/null | grep -q LANE_RESTART && [ ! -f "$L/.code_seen_$(tail -1 "$L/code.log" | cut -d' ' -f3)" ] && { touch "$L/.code_seen_$(tail -1 "$L/code.log" | cut -d' ' -f3)" "$AL/STOP_NOW"; say "new lane.py - lane restarts at its round end"; }
    [ "$DRY" != "1" ] && python "$O/orch_lock.py" refresh >> "$L/beat.log" 2>&1
    n=$((n + 1)); if [ $((n % 3)) -eq 0 ]; then python "$O/orch_io.py" sync >> "$L/sync.log" 2>&1; python "$O/orch_beat.py" logs >> "$L/beat.log" 2>&1; fi
    sleep 300; done ) &

# main clock: stop at RUN_MIN, or earlier when the owner / health check writes s2work/orch/STOP
while [ $(( ($(date +%s) - T0) / 60 )) -lt "$RUN_MIN" ]; do
  sleep 60
  python "$O/orch_lock.py" stopasked && { say "stop asked"; break; }
  if [ $(( ($(date +%s) - T0) % 1800 )) -lt 60 ]; then say "alive | $(python "$O/orch_beat.py" counts 2>/dev/null)"; fi
done

say "stopping: loops end now, lane at its round end (max 15 min)"
touch "$MB_DATA/.journal/STOP_LOOPS" "$AL/STOP_NOW"
for pf in "$L"/ghjob_*.pid; do [ -e "$pf" ] && kill -TERM -- "-$(cat "$pf")" 2>/dev/null; done   # fleet jobs: saved PIDs only (state files are written atomically)
for i in $(seq 1 90); do pgrep -f "python -u lane.py" >/dev/null || break; sleep 10; done
sleep 20
python "$O/orch_io.py" snapshot > "$L/snapshot.log" 2>&1; say "snapshot: $(tail -1 "$L/snapshot.log" | tr -cd '0-9 |a-z:' | cut -c1-60)"
python "$O/orch_beat.py" logs >> "$L/beat.log" 2>&1
if [ "$DRY" = "1" ]; then   # trial report: what it WOULD have done (counts), logs to s2work/orch/logs/<run>/ for the laptop to compare
  J="$MB_DATA/.journal/deleted.txt"
  say "TRIAL would have: inbox jobs $(grep -c '/DRY-R2-PutObject/s2work/ai_lane/workers/w[0-9]*/inbox/' "$J" 2>/dev/null) | GitHub POSTs $(grep -c '/DRY-GH-POST' "$J" 2>/dev/null) | other R2 writes $(grep -c '/DRY-R2-' "$J" 2>/dev/null)"
  say "TRIAL lane: $(python "$O/orch_beat.py" counts 2>/dev/null) | errors in lane log: $(grep -c 'error' "$AL/lane.log" 2>/dev/null)"
  cp "$J" "$L/trial_journal.txt" 2>/dev/null
  ORCH_DRY=0 PYTHONPATH= python "$O/orch_beat.py" logs >> "$L/beat.log" 2>&1 && say "trial logs saved to R2"
fi
if [ "$DRY" != "1" ]; then
  python "$O/orch_lock.py" release
  if ! python "$O/orch_lock.py" stopasked; then python "$O/orch_lock.py" next && say "next run requested"; fi
fi
say "run finished"
