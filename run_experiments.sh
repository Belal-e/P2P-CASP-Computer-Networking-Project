#!/usr/bin/env bash

set -euo pipefail
#   -e          -> stop immediately if any command fails (returns non-zero)
#   -u          -> crash on misspelled or undefined variables instead of treating them as empty
#   -o pipefail -> catch errors anywhere inside a pipe (cmd1 | cmd2), not just the last command


#GATEKEEPER & MODE SELECTION ==========================
#$EUID is the effective user ID; root is always 0. Needed because tc and tcpdump require admin rights
if [[ $EUID -ne 0 ]]; then
    echo "Run with sudo: sudo ./run_experiments.sh [--dry-run]" >&2  # >&2 sends the error message to stderr
    exit 1                                                   
fi

DRY_RUN=false                         #Default to real benchmark mode (runs server.py & client.py)

# ${1:-} safely reads the 1st CLI argument, defaulting to empty string so set -u does not complain
if [[ "${1:-}" == "--dry-run" ]]; then
    DRY_RUN=true                      #Flip to lightweight probe mode if --dry-run was passed
fi


#CONFIGURATION VARIABLES ==========================
IFACE="lo"                                          #Loopback network interface (127.0.0.1)
SCENARIOS=("baseline" "loss5" "asym_delay" "churn") #Array of the 4 required Phase 2 test scenarios
SEEDS=(101 102 103 104 105)                         #5 fixed seeds -> 4 scenarios x 5 runs = 20 total trials
PCAP_RUNS=2                                         #Record .pcap on first 2 runs/scenario -> 4 x 2 = 8 .pcaps
RESULTS_ROOT="results"                              #Top-level folder where all timestamped run folders land
RUN_TIMEOUT=60                                      # Max seconds per process so a frozen client cannot hang the suite
CHURN_KILL_DELAY=0.9                                #Wait time (seconds) before hard-killing Client 2 in churn mode

ACTIVE_PIDS=()                                      #Tracks running Python PIDs so cleanup() can kill stragglers
TCPDUMP_PID=""                                      #Tracks the background tcpdump PID so we can flush & close it cleanly


#CLEANUP HELPERS & EMERGENCY SAFETY BREAKER =============================
#Wipes any active tc/netem rule off loopback
#"2>/dev/null || true" hides errors if lo is already clean
clear_netem() {
    tc qdisc del dev "$IFACE" root 2>/dev/null || true
}

#Gracefully stops the packet recorder so the .pcap file flushes its buffer and closes its header
stop_pcap() {
    if [[ -n "$TCPDUMP_PID" ]]; then                # -n checks if TCPDUMP_PID is non-empty (recorder is running)
        kill -INT "$TCPDUMP_PID" 2>/dev/null || true # Send SIGINT (like Ctrl+C), NOT kill -9, to avoid corrupt .pcaps
        wait "$TCPDUMP_PID" 2>/dev/null || true     # Wait until tcpdump finishes writing to disk
        TCPDUMP_PID=""                              # Clear variable so we do not try stopping it twice
    fi
}

#Terminates any background Python processes still alive if the script aborts early
kill_active() {
    # Weird-looking ${arr[@]+"${arr[@]}"} safely expands the array without crashing under set -u when empty
    for pid in "${ACTIVE_PIDS[@]+"${ACTIVE_PIDS[@]}"}"; do
        kill "$pid" 2>/dev/null || true             # Send polite SIGTERM to each tracked PID
    done
    ACTIVE_PIDS=()                                  # Reset the tracking array
}

#Master teardown function—runs automatically at the end of the script no matter what happens
cleanup() {
    echo ""
    echo "[CLEANUP] Stopping processes and resetting $IFACE..."
    stop_pcap                                       # Flush and close tcpdump if still recording
    kill_active                                     # Kill any leftover server/client processes
    clear_netem                                     # Remove all tc rules so loopback goes back to <1 ms
    # Because we ran with sudo, new files belong to root; hand results/ back to your normal user ($SUDO_USER)
    if [[ -n "${SUDO_USER:-}" && -d "$RESULTS_ROOT" ]]; then
        chown -R "$SUDO_USER:$SUDO_USER" "$RESULTS_ROOT"
    fi
}

trap cleanup EXIT               # Always execute cleanup() when the script finishes or errors out
trap 'exit 130' INT TERM        # If you hit Ctrl+C (INT) or kill (TERM), exit 130 -> triggers EXIT cleanup once


#NETWORK IMPAIRMENT SWITCHBOARD (tc / netem) =========================
apply_netem() {
    local scenario="$1"         # Read the 1st argument passed to this function into a local variable
    clear_netem                 # Always demolish old tollbooths first to prevent rule collisions

    case "$scenario" in         # Match the scenario name (like a switch statement)
        baseline|churn)
            # Both baseline and churn run on clean loopback (churn only kills Client 2 mid-run)
            echo "[NETEM] $scenario -> clean loopback (<1 ms, 0% loss)"
            ;;                  # End of this case branch
        loss5)
            # Attach a global 5% random packet-drop rule across all traffic on loopback
            tc qdisc replace dev "$IFACE" root netem loss 5%
            echo "[NETEM] $scenario -> 5% random loss on all traffic"
            ;;
        asym_delay)
            # Create a 4-lane priority splitter at root (1:); normal traffic uses bands 1:1-1:3, leaving 1:4 isolated
            tc qdisc replace dev "$IFACE" root handle 1: prio bands 4
            # Attach 100ms +/- 20ms jitter delay ONLY onto the isolated 4th lane (parent 1:4)
            tc qdisc add dev "$IFACE" parent 1:4 handle 40: netem delay 100ms 20ms
            # Loop over Clients 1 & 2's ports (5001, 5002) and steer their UDP packets into slow lane 1:4
            for port in 5001 5002; do
                # Match IPv4 protocol 17 (UDP, mask 0xff) AND destination port $port (mask 0xffff) -> send to flowid 1:4
                tc filter add dev "$IFACE" protocol ip parent 1:0 prio 1 u32 \
                    match ip protocol 17 0xff match ip dport "$port" 0xffff flowid 1:4
            done
            echo "[NETEM] $scenario -> 100ms +/- 20ms delay on UDP ports 5001 & 5002"
            ;;
        *)
            #Catch-all guard in case a typo gets passed as a scenario name
            echo "Unknown scenario: $scenario" >&2
            exit 1
            ;;
    esac                        #End of case block ("case" spelled backward)
}


#SINGLE-TRIAL RUNNER (1 SCENARIO x 1 SEED) =========================
run_trial() {
    local scenario="$1"         # e.g., "loss5"
    local run_num="$2"          # 1-based trial counter (1 through 5)
    local seed="$3"             # Deterministic seed (101 through 105)

    local timestamp
    timestamp=$(date +"%Y%m%d_%H%M%S")                              # Format current time as YYYYMMDD_HHMMSS
    local run_dir="${RESULTS_ROOT}/${scenario}_${timestamp}_seed${seed}" # Unique evidence folder for this run
    mkdir -p "$run_dir"                                             # Create folder (and results/ parent if missing)

    echo "=== [$scenario | Run ${run_num}/${#SEEDS[@]} | Seed $seed] -> $run_dir ==="
    apply_netem "$scenario"                                         # Turn on the scenario's network rules

    # Start the packet dashcam only on the first PCAP_RUNS (2) trials of each scenario
    if (( run_num <= PCAP_RUNS )); then
        # -U flushes packets immediately; -Z root avoids WSL /mnt/c/ permission errors; BPF filter keeps only ports 5000-5004
        tcpdump -U -Z root -i "$IFACE" 'udp and portrange 5000-5004' \
            -w "${run_dir}/capture.pcap" 2>/dev/null &
        TCPDUMP_PID=$!          # $! grabs the PID of the background command we just launched (tcpdump)
        sleep 0.3               # Give tcpdump 300ms to finish opening the socket before traffic starts
    fi

    if [[ "$DRY_RUN" == true ]]; then
        # --- DRY-RUN BRANCH: Tests tc rules & fills .pcap without needing finished Python code ---
        # Inline Python sends 1 UDP packet to each client port (5001-5004) and logs latency or drops
        python3 -c 'import socket, time
for p in (5001, 5002, 5003, 5004):
    r = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); r.bind(("127.0.0.1", p)); r.settimeout(0.25) # Receiver socket on port p
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)                                               # Sender socket
    t = time.perf_counter(); s.sendto(b"dry_run", ("127.0.0.1", p))                                    # Timestamp & fire 1 UDP probe
    try: r.recvfrom(32); print(f"Port {p}: {(time.perf_counter()-t)*1000:.1f} ms")                     # Log measured delivery time
    except socket.timeout: print(f"Port {p}: DROPPED")                                                 # Log packet drop (expected ~5% in loss5)
    r.close(); s.close()' > "${run_dir}/dry_run.log"  # Redirect Python output into this trial folder

        # In churn dry-run mode, spawn a dummy background process and verify kill -9 works cleanly
        if [[ "$scenario" == "churn" ]]; then
            sleep 5 &                                              # Fake Client 2 running in background
            local dummy_c2=$!                                      # Save its PID
            sleep 0.2                                              # Let it run briefly
            kill -9 "$dummy_c2" 2>/dev/null || true                # Hard-kill it (SIGKILL)
            wait "$dummy_c2" 2>/dev/null || true                   # Reap the dead process cleanly
            echo "Simulated kill -9 on dummy Client 2 (PID $dummy_c2)" >> "${run_dir}/dry_run.log" # Append note to log
        fi
    else
        # --- REAL BENCHMARK BRANCH: Launches your team's server.py and 4 client.py instances ---
        # Pass seed & folder via env vars; run unbuffered so SIGTERM doesn't lose output; save stdout+stderr to server.log
        P2P_SEED="$seed" P2P_RUN_DIR="$run_dir" \
            timeout "$RUN_TIMEOUT" python3 -u server.py > "${run_dir}/server.log" 2>&1 &
        local srv_pid=$!                                           # Save server PID so we can shut it down later
        ACTIVE_PIDS=("$srv_pid")                                   # Register server PID with emergency cleanup
        sleep 0.3                                                  # Give server 300ms to bind port 5000 before clients connect

        local client_pids=()                                       # Array to store the 4 client PIDs (0-indexed: 0..3)
        for id in 1 2 3 4; do
            local port=$((5000 + id))                              # Compute ports 5001, 5002, 5003, 5004
            # Launch client <id> on <port> in background and save all console output to client_<id>.log
            P2P_SEED="$seed" P2P_RUN_DIR="$run_dir" \
                timeout -s INT "$RUN_TIMEOUT" python3 -u client.py "$id" "$port" \
                > "${run_dir}/client_${id}.log" 2>&1 &
            local c_pid=$!                                         # Capture this client's PID
            client_pids+=("$c_pid")                                # Append to local client array
            ACTIVE_PIDS+=("$c_pid")                                # Register with global emergency cleanup
        done

        # Peer Churn scenario: abruptly assassinate Client 2 mid-transfer
        if [[ "$scenario" == "churn" ]]; then
            sleep "$CHURN_KILL_DELAY"                              # Wait until transfer is roughly halfway (~50%)
            # Bash arrays start at index 0, so index [1] is Client 2!
            kill -9 "${client_pids[1]}" 2>/dev/null || true        # SIGKILL: instant crash with zero cleanup
            echo "[CHURN] Killed Client 2 (PID ${client_pids[1]}) at ${CHURN_KILL_DELAY}s"
        fi

        # Block until all 4 clients finish; "|| true" prevents killed Client 2 (exit 137) from aborting the script
        for c_pid in "${client_pids[@]}"; do
            wait "$c_pid" 2>/dev/null || true
        done

        kill "$srv_pid" 2>/dev/null || true                        # Shut down server once all clients finish
        wait "$srv_pid" 2>/dev/null || true                        # Wait for server to release port 5000 completely
        ACTIVE_PIDS=()                                             # Clear active list before next trial
    fi

    stop_pcap                                                      # Flush and close .pcap for this trial
    clear_netem                                                    # Wipe tc rules before starting next trial
}

# ============================================================
# 6. MAIN EXECUTION LOOP (4 SCENARIOS x 5 SEEDS = 20 RUNS)
# ============================================================

echo "Starting P2P-CASP test suite (DRY_RUN=$DRY_RUN)..."
for scenario in "${SCENARIOS[@]}"; do                              # Outer loop: baseline, loss5, asym_delay, churn
    # ${!SEEDS[@]} expands to the array indices (0 1 2 3 4) so we have both run number and seed value
    for i in "${!SEEDS[@]}"; do
        run_trial "$scenario" "$((i + 1))" "${SEEDS[$i]}"          # Pass scenario, 1-based run #, and seed
    done
done

if [[ "$DRY_RUN" == false ]]; then
    echo "Verifying Phase 2 results..."
    python3 verify_phase2.py
else
    echo "Skipping Phase 2 verification in dry-run mode."
fi

echo "All runs finished. Artifacts saved in ./${RESULTS_ROOT}/"