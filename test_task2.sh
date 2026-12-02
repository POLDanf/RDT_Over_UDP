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

    python3 channel.py --profile "$profile" 2> channel.log >/dev/null &
    CHAN_PID=$!
    sleep 0.2

    python3 rdtReceiver.py --channel 51002 --out "$outfile" --protocol gbn --trace recv.log &
    local rcv_pid=$!
    sleep 0.2
    if ! kill -0 "$rcv_pid" 2>/dev/null; then
        echo "FAIL: rdtReceiver.py exited prematurely on startup!"
        exit 1
    fi

    if ! timeout 30 python3 rdtSender.py --channel 51001 --in "$infile" --protocol gbn --trace send.log; then
        echo "FAIL ($profile): sender timed out or exited non-zero!"
        tail -n 10 send.log recv.log
        exit 1
    fi

    wait "$rcv_pid"
    local rcv_status=$?

    kill "$CHAN_PID" 2>/dev/null || true
    wait "$CHAN_PID" 2>/dev/null || true
    CHAN_PID=""

    if [ "$rcv_status" -ne 0 ]; then
        echo "FAIL ($profile): receiver exit code $rcv_status"
        exit 1
    fi

    if ! cmp -s "$infile" "$outfile"; then
        echo "FAIL ($profile): $infile and $outfile differ!"
        exit 1
    fi
}

echo "=== 1. Unit Check: Cumulative ACK Window & markAcked() ==="
python3 -c "import segment
# Non-wrapping Task 2 window checks (base=2, WINDOW=4 -> {2, 3, 4, 5})
assert segment.inWindow(2, 2, 4) is True
assert segment.inWindow(5, 2, 4) is True
assert segment.inWindow(6, 2, 4) is False
assert segment.inWindow(1, 2, 4) is False

# Cumulative markAcked sliding base past multiple slots at once
b = segment.RdtBuffer(4)
for i in range(4):
    b.putNext(segment.RDTSegment(seqNum=i, length=1, payload=bytes([i])))
for i in range(3):
    assert b.markAcked(i) is True
assert b.base == 3 and b.outstanding() == 1
print('Unit assertions passed!')"

echo ""
echo "=== 2. Go-Back-N Loss Profile (20,000 bytes, WINDOW=4) ==="
head -c 20000 /dev/urandom > fileSent
start_t=$(date +%s.%N)
run_transfer "loss" "fileSent"
end_t=$(date +%s.%N)
elapsed_w4=$(python3 -c "print(f'{float($end_t) - float($start_t):.2f}')")

send_cnt=$(grep -c 'ev=SEND' send.log || true)
to_cnt=$(grep -c 'ev=TIMEOUT' send.log || true)
deliver_cnt=$(grep -c 'ev=DELIVER' recv.log || true)
echo "IDENTICAL | Time=${elapsed_w4}s | SEND=$send_cnt | TIMEOUT=$to_cnt | DELIVER=$deliver_cnt (expected 200)"

echo ""
echo "=== 3. Verify Window Invariant (next - base <= win on every SEND) ==="
python3 -c "
bad = []
with open('send.log') as f:
    for line in f:
        if 'ev=SEND' in line:
            parts = dict(p.split('=') for p in line.split() if '=' in p)
            base, nxt, win = int(parts['base']), int(parts['next']), int(parts['win'])
            if nxt - base > win:
                bad.append(line.strip())
assert not bad, f'Window exceeded on {len(bad)} lines, e.g.: {bad[0]}'
print('Window invariant verified across all SEND events!')"

echo ""
echo "=== 4. Inspect First Timeout Burst (should resend all [base, next)) ==="
grep -A4 'ev=TIMEOUT' send.log | head -5 || echo "No timeouts occurred on this run."

echo ""
echo "=== 5. Reorder Profile (Out-of-Order Drop & Re-ACK Check) ==="
run_transfer "reorder" "fileSent"
drop_cnt=$(grep -c 'ev=DROP.*reason=window' recv.log || true)
deliver_reorder=$(grep -c 'ev=DELIVER' recv.log || true)
echo "IDENTICAL | DELIVER=$deliver_reorder (expected 200) | Out-of-order DROPs=$drop_cnt"

echo ""
echo "=== 6. Window Scaling Comparison (WINDOW=1 vs WINDOW=4 vs WINDOW=8) ==="
cp config.py config.py.bak
trap 'mv config.py.bak config.py; cleanup' EXIT

for w in 1 4 8; do
    sed -i "s/^WINDOW = .*/WINDOW = $w/" config.py
    t0=$(date +%s.%N)
    run_transfer "loss" "fileSent"
    t1=$(date +%s.%N)
    dt=$(python3 -c "print(f'{float($t1) - float($t0):.2f}')")
    echo "  WINDOW=$w -> IDENTICAL in ${dt}s (SEND=$(grep -c 'ev=SEND' send.log))"
done

rm -f fileSent fileRcvd channel.log recv.log send.log
echo ""
echo "=== ALL TASK 2 TESTS PASSED ==="