#!/bin/bash
set -e

echo "=== 1. Testing pack() and checksum() ==="
python3 -c "import segment, struct
s = segment.RDTSegment(seqNum=7, flags=0x00, length=3, payload=b'abc')
d = s.pack()
print('len & hex:', len(d), d[:16].hex())
print('unpacked :', struct.unpack('!IIBxHHH', d[:16]))
print('verifies :', segment.checksum(d) == 0)
print('roundtrip:', segment.RDTSegment.unpack(d).seqNum == 7)"

echo ""
echo "=== 2. Testing RDTSegment.validate() ==="
python3 -c "import segment
V = segment.RDTSegment.validate
good = segment.RDTSegment(seqNum=7, flags=0x00, length=3, payload=b'abc').pack()
print('clean data  :', V(good))
bad = bytearray(good); bad[0] ^= 0x01
print('one bit flip:', V(bytes(bad)))
print('reserved bit:', V(segment.RDTSegment(seqNum=7, flags=0x04, length=3, payload=b'abc').pack()))
print('wrong length:', V(segment.RDTSegment(seqNum=7, flags=0x00, length=2, payload=b'abc').pack()))
for f in (0x00, 0x01, 0x02, 0x03):
    seg = segment.RDTSegment(seqNum=7, ackNum=4, flags=f, rcvWin=2)
    back = segment.RDTSegment.unpack(seg.pack())
    print('flags 0x%02X  :' % f, V(seg.pack()), back.isAck, back.isFin)"

echo ""
echo "=== 3. Testing RdtBuffer.getNext() ==="
python3 -c "import threading, time, segment
b = segment.RdtBuffer(4)
print('empty        :', b.freeSlots(), b.outstanding())
for i in range(3):
    b.putNext(segment.RDTSegment(seqNum=i, length=1, payload=bytes([i])))
print('after 3 puts :', b.freeSlots(), b.outstanding())
print('firstEmpty   :', b.firstEmpty())
print('get(1).seqNum:', b.get(1).seqNum)
print('drained      :', [b.getNext().seqNum for _ in range(3)])
print('now empty    :', b.freeSlots(), b.outstanding())
t = threading.Thread(target=lambda: (time.sleep(0.3), b.putNext(segment.RDTSegment(seqNum=9, length=1, payload=b'z'))))
t.start(); start = time.monotonic()
seg = b.getNext()
print('blocked for  : %.1fs, got seq %d' % (time.monotonic()-start, seg.seqNum))
b.close()
print('after close  :', b.getNext())"