#!/bin/bash
set -e

CHAN_PID=""
RCV_PID=""
cp config.py config.py.bak
cleanup() {
    mv -f config.py.bak config.py 2>/dev/null || true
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
    local protocol="$2"
    local infile="$3"
    local outfile="fileRcvd"

    rm -f "$outfile" recv.log send.log

    python3 channel.py --profile "$profile" --quiet &
    CHAN_PID=$!
    sleep 0.2

    python3 rdtReceiver.py --channel 51002 --out "$outfile" --protocol "$protocol" --trace recv.log &
    RCV_PID=$!
    sleep 0.2

    set +e
    timeout 90 python3 rdtSender.py --channel 51001 --in "$infile" --protocol "$protocol" --trace send.log
    local snd_status=$?
    wait "$RCV_PID"
    local rcv_status=$?
    set -e
    RCV_PID=""

    kill "$CHAN_PID" 2>/dev/null || true
    wait "$CHAN_PID" 2>/dev/null || true
    CHAN_PID=""

    if [ "$snd_status" -ne 0 ] || [ "$rcv_status" -ne 0 ]; then
        echo "FAIL ($protocol / $profile): exit codes sender=$snd_status receiver=$rcv_status"
        tail -n 10 send.log recv.log
        exit 1
    fi

    if ! cmp -s "$infile" "$outfile"; then
        echo "FAIL ($protocol / $profile): $infile and $outfile differ!"
        exit 1
    fi
}

echo "=== 1. Unit Check: Wraparound & Selective Repeat Buffer ==="
python3 -c "import config, segment
config.SEQ_BITS = 3
assert segment.inWindow(7, 6, 4) is True
assert segment.inWindow(1, 6, 4) is True
assert segment.inWindow(5, 6, 4) is False
assert segment.windowLimit('gbn') == 7
assert segment.windowLimit('sr') == 4

config.WINDOW = 5
assert segment.checkWindow('gbn') == 5
try:
    segment.checkWindow('sr')
    assert False, 'Expected SystemExit for SR with WINDOW=5, SEQ_BITS=3'
except SystemExit:
    pass

rb = segment.RdtBuffer(4)
assert rb.putSeqNum(segment.RDTSegment(seqNum=2, payload=b'c'), 2) is True
assert rb.putSeqNum(segment.RDTSegment(seqNum=1, payload=b'b'), 1) is True
assert rb.putSeqNum(segment.RDTSegment(seqNum=2, payload=b'dup'), 2) is False
assert rb.putSeqNum(segment.RDTSegment(seqNum=4, payload=b'oob'), 4) is False
assert rb.firstEmpty() == 0
assert rb.putSeqNum(segment.RDTSegment(seqNum=0, payload=b'a'), 0) is True
assert rb.firstEmpty() == 3
assert [rb.getNext().payload for _ in range(3)] == [b'a', b'b', b'c']
print('Unit assertions passed!')"

echo ""
echo "=== 2. Selective Repeat vs Go-Back-N on Loss Profile (20,000 bytes) ==="
head -c 20000 /dev/urandom > fileSent
run_transfer "loss" "gbn" "fileSent"
gbn_sends=$(grep -c 'ev=SEND' send.log)

run_transfer "loss" "sr" "fileSent"
sr_sends=$(grep -c 'ev=SEND' send.log)

echo "IDENTICAL | GBN SEND=$gbn_sends vs SR SEND=$sr_sends"
if [ "$sr_sends" -ge "$gbn_sends" ]; then
    echo "FAIL: Expected SR sends ($sr_sends) < GBN sends ($gbn_sends)"
    exit 1
fi

echo "--- Inspect First SR Timeout (should resend only 1 segment) ---"
grep -A2 'ev=TIMEOUT' send.log | head -3 || echo "No timeouts occurred on SR run."

echo ""
echo "=== 3. Wraparound Test: SEQ_BITS=3, WINDOW=4 on Hostile Profile (10,000 bytes) ==="
sed -i "s/^SEQ_BITS = .*/SEQ_BITS = 3/" config.py
sed -i "s/^WINDOW = .*/WINDOW = 4/" config.py
head -c 10000 /dev/urandom > fileWrap

for proto in gbn sr; do
    run_transfer "hostile" "$proto" "fileWrap"
    echo "  Protocol '$proto' with SEQ_BITS=3: IDENTICAL (DELIVER=$(grep -c 'ev=DELIVER' recv.log))"
done

echo ""
echo "=== 4. Handout Stress Check: SEQ_BITS=4, WINDOW=4, 100 kB on Hostile Profile ==="
sed -i "s/^SEQ_BITS = .*/SEQ_BITS = 4/" config.py
head -c 100000 /dev/urandom > file100k
run_transfer "hostile" "sr" "file100k"
echo "  100 kB SR with SEQ_BITS=4: IDENTICAL (DELIVER=$(grep -c 'ev=DELIVER' recv.log) / 1000)"

rm -f fileSent fileWrap file100k fileRcvd recv.log send.log
echo ""
echo "=== ALL TASK 5 TESTS PASSED ==="