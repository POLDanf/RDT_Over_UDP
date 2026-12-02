#!/bin/bash
set -e

CHAN_PID=""
cleanup() {
    if [ -n "$CHAN_PID" ] && kill -0 "$CHAN_PID" 2>/dev/null; then
        kill "$CHAN_PID" 2>/dev/null || true
        wait "$CHAN_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

run_transfer() {
    local profile="$1"
    local infile="$2"
    local outfile="fileRcvd"

    rm -f "$outfile" channel.log recv.log send.log

    # Start channel in background
    python3 channel.py --profile "$profile" 2> channel.log >/dev/null &
    CHAN_PID=$!
    sleep 0.2

    # Start receiver in background
    python3 rdtReceiver.py --channel 51002 --out "$outfile" --protocol gbn --trace recv.log &
    local rcv_pid=$!
    sleep 0.1

    # Run sender in foreground
    python3 rdtSender.py --channel 51001 --in "$infile" --protocol gbn --trace send.log
    local snd_status=$?

    wait "$rcv_pid"
    local rcv_status=$?

    kill "$CHAN_PID" 2>/dev/null || true
    wait "$CHAN_PID" 2>/dev/null || true
    CHAN_PID=""

    if [ "$snd_status" -ne 0 ] || [ "$rcv_status" -ne 0 ]; then
        echo "FAIL ($profile): exit codes sender=$snd_status receiver=$rcv_status"
        exit 1
    fi

    if ! cmp -s "$infile" "$outfile"; then
        echo "FAIL ($profile): $infile and $outfile differ!"
        exit 1
    fi
}

echo "=== 1. Loss Profile (2000 bytes) ==="
head -c 2000 /dev/urandom > fileSent
run_transfer "loss" "fileSent"
echo "IDENTICAL | SEND=$(grep -c 'ev=SEND' send.log) | DELIVER=$(grep -c 'ev=DELIVER' recv.log)"

echo "=== 2. Corrupt Profile ==="
run_transfer "corrupt" "fileSent"
chan_corrupt=$(grep -c 'CORRUPT' channel.log || true)
recv_corrupt=$(grep -c 'ev=CORRUPT' recv.log || true)
echo "IDENTICAL | channel CORRUPT=$chan_corrupt | receiver ev=CORRUPT=$recv_corrupt"

echo "=== 3. Dup Profile (No Duplicate Delivery) ==="
run_transfer "dup" "fileSent"
echo "IDENTICAL | DELIVER=$(grep -c 'ev=DELIVER' recv.log) (expected 20) | DROP reason lines=$(grep -c 'reason=' recv.log || true)"

echo "=== 4. Non-multiple of MSS (2050 bytes) ==="
head -c 2050 /dev/urandom > fileOdd
run_transfer "loss" "fileOdd"
echo "IDENTICAL (2050 bytes)"

echo "=== 5. Empty File (0 bytes) ==="
: > fileEmpty
run_transfer "loss" "fileEmpty"
echo "IDENTICAL (0 bytes)"

echo "=== 6. Hostile Profile (10 runs in a row) ==="
for run in {1..10}; do
    run_transfer "hostile" "fileSent"
    echo "  Run $run/10: IDENTICAL (SEND=$(grep -c 'ev=SEND' send.log), DELIVER=$(grep -c 'ev=DELIVER' recv.log))"
done

rm -f fileSent fileRcvd fileOdd fileEmpty channel.log recv.log send.log
echo "=== ALL TASK 1 TESTS PASSED ==="