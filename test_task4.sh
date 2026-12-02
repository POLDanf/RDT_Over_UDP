#!/bin/bash
set -e

CHAN_PID=""
RCV_PID=""
cleanup() {
    for pid in "$RCV_PID" "$CHAN_PID"; do
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
}
trap cleanup EXIT

run_transfer() {
    local profile="$1"
    local infile="$2"
    local outfile="fileRcvd"

    rm -f "$outfile" recv.log send.log

    python3 channel.py --profile "$profile" --quiet &
    CHAN_PID=$!
    sleep 0.2

    python3 rdtReceiver.py --channel 51002 --out "$outfile" --protocol gbn --trace recv.log &
    RCV_PID=$!
    sleep 0.2

    set +e
    timeout 30 python3 rdtSender.py --channel 51001 --in "$infile" --protocol gbn --trace send.log
    local snd_status=$?
    wait "$RCV_PID"
    local rcv_status=$?
    set -e
    RCV_PID=""

    kill "$CHAN_PID" 2>/dev/null || true
    wait "$CHAN_PID" 2>/dev/null || true
    CHAN_PID=""

    if [ "$snd_status" -ne 0 ] || [ "$rcv_status" -ne 0 ]; then
        echo "FAIL ($profile): exit codes sender=$snd_status receiver=$rcv_status"
        tail -n 10 send.log recv.log
        exit 1
    fi

    if ! cmp -s "$infile" "$outfile"; then
        echo "FAIL ($profile): $infile and $outfile differ!"
        exit 1
    fi
}

echo "=== 1. Hostile Profile Teardown & FIN/FIN-ACK Trace Check (20,000 bytes) ==="
head -c 20000 /dev/urandom > fileSent
run_transfer "hostile" "fileSent"
echo "IDENTICAL | receiver exit 0 | sender exit 0"
echo "--- Last 4 lines of send.log (check flags=0x2 FIN and flags=0x3 FIN|ACK) ---"
tail -n 4 send.log

echo ""
echo "=== 2. All Six Profiles (5 runs each, checking clean exit status 0) ==="
head -c 5000 /dev/urandom > fileMed
for profile in clean loss corrupt dup reorder hostile; do
    for run in {1..5}; do
        run_transfer "$profile" "fileMed"
    done
    echo "  Profile '$profile': 5/5 runs IDENTICAL with exit status 0"
done

echo ""
echo "=== 3. Receiver Killed Mid-Transfer (Sender Must Exit Non-Zero in Bounded Time) ==="
rm -f fileRcvd send.log recv.log
python3 channel.py --profile clean --quiet &
CHAN_PID=$!
sleep 0.2

python3 rdtReceiver.py --channel 51002 --out fileRcvd --protocol gbn --slow 100 --trace recv.log &
RCV_PID=$!
sleep 0.2

set +e
timeout 20 python3 rdtSender.py --channel 51001 --in fileSent --protocol gbn --trace send.log 2>/dev/null &
SND_PID=$!
sleep 0.6
kill -9 "$RCV_PID" 2>/dev/null || true
wait "$RCV_PID" 2>/dev/null || true
RCV_PID=""

wait "$SND_PID"
snd_abort_status=$?
set -e

kill "$CHAN_PID" 2>/dev/null || true
wait "$CHAN_PID" 2>/dev/null || true
CHAN_PID=""

if [ "$snd_abort_status" -eq 0 ] || [ "$snd_abort_status" -eq 124 ]; then
    echo "FAIL: sender exited with status $snd_abort_status (expected non-zero failure, not 0 or timeout 124)"
    exit 1
fi
echo "PASS: sender exited non-zero (status=$snd_abort_status) within bounded time after receiver died"

rm -f fileSent fileMed fileRcvd send.log recv.log
echo ""
echo "=== ALL TASK 4 TESTS PASSED ==="