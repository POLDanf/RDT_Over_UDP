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

run_slow_transfer() {
    local profile="$1"
    local infile="$2"
    local slow_ms="$3"
    local outfile="fileRcvd"

    rm -f "$outfile" recv.log send.log

    python3 channel.py --profile "$profile" --quiet &
    CHAN_PID=$!
    sleep 0.2

    python3 rdtReceiver.py --channel 51002 --out "$outfile" --protocol gbn --slow "$slow_ms" --trace recv.log &
    local rcv_pid=$!
    sleep 0.2
    if ! kill -0 "$rcv_pid" 2>/dev/null; then
        echo "FAIL: rdtReceiver.py exited prematurely on startup!"
        exit 1
    fi

    if ! timeout 45 python3 rdtSender.py --channel 51001 --in "$infile" --protocol gbn --trace send.log; then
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

echo "=== 1. Flow Control & Zero-Window Probe Test (--slow 200, 3000 bytes) ==="
head -c 3000 /dev/urandom > fileSent
run_slow_transfer "loss" "fileSent" 200

echo "IDENTICAL"
echo ""
echo "=== 2. Inspect win=0 Zero-Window Probe Events (grep -A2 'win=0' send.log | head -4) ==="
grep -A2 'win=0' send.log | head -4 || { echo "FAIL: win=0 never appeared in send.log!"; exit 1; }

echo ""
echo "=== 3. Verify rcvWin Drops Below RCV_BUF & Sender Respects Advertised Window ==="
python3 -c "
import config

# Check receiver's advertised win actually dropped below RCV_BUF
rcv_wins = []
with open('recv.log') as f:
    for line in f:
        if 'ev=SEND' in line:
            parts = dict(p.split('=') for p in line.split() if '=' in p)
            rcv_wins.append(int(parts['win']))

assert min(rcv_wins) < config.RCV_BUF, f'rcvWin never dropped below RCV_BUF ({config.RCV_BUF})'
assert 0 in rcv_wins, 'Receiver never advertised win=0!'

# Check sender never admitted more than win segments on brand-new transmissions
highest_new_seq = -1
with open('send.log') as f:
    for line in f:
        if 'ev=SEND' in line:
            parts = dict(p.split('=') for p in line.split() if '=' in p)
            seq = int(parts['seq'])
            base, nxt, win = int(parts['base']), int(parts['next']), int(parts['win'])
            if seq > highest_new_seq:
                highest_new_seq = seq
                out = nxt - base
                if win == 0:
                    assert out <= 1, f'More than 1 probe sent while win=0: {line.strip()}'
                else:
                    assert out <= win, f'Sender exceeded advertised window: {line.strip()}'

print(f'Verified: rcvWin dropped to {min(rcv_wins)} and sender respected window limits!')"

echo ""
echo "=== 4. Edge Case: RCV_BUF = 1 with --slow 200 (1500 bytes) ==="
cp config.py config.py.bak
trap 'mv config.py.bak config.py; cleanup' EXIT

sed -i "s/^RCV_BUF = .*/RCV_BUF = 1/" config.py
head -c 1500 /dev/urandom > fileSmall
run_slow_transfer "loss" "fileSmall" 200
echo "IDENTICAL with RCV_BUF=1 | DELIVER=$(grep -c 'ev=DELIVER' recv.log) (expected 15)"

rm -f fileSent fileSmall fileRcvd recv.log send.log
echo ""
echo "=== ALL TASK 3 TESTS PASSED ==="