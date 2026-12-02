#!/usr/bin/env python3
"""Comprehensive test suite for CMPT 371 Project 3 (Tasks 1 through 5).

Place this file in the same directory as segment.py, rdtSender.py,
rdtReceiver.py, channel.py, and config.py, then run:
    python3 test.py
"""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import config
import segment


def free_udp_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def parse_trace(path):
    events = []
    if not os.path.exists(path):
        return events
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line or "ev=" not in line:
                continue
            kv = {}
            for tok in line.split():
                if "=" in tok:
                    k, v = tok.split("=", 1)
                    kv[k] = v
            events.append(kv)
    return events


class RdtProjectTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="rdt_test_")
        for fname in ("segment.py", "rdtSender.py", "rdtReceiver.py", "channel.py", "config.py"):
            shutil.copy2(os.path.join(HERE, fname), os.path.join(self.tmpdir, fname))

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def write_config(self, mss=100, window=4, rcv_buf=8, seq_bits=16, rto_init=0.15, persist=0.50):
        cfg = (
            f"MSS = {mss}\n"
            f"WINDOW = {window}\n"
            f"RCV_BUF = {rcv_buf}\n"
            f"SEQ_BITS = {seq_bits}\n"
            f"RTO_INIT = {rto_init}\n"
            f"PERSIST = {persist}\n"
            f'HOST = "127.0.0.1"\n'
        )
        with open(os.path.join(self.tmpdir, "config.py"), "w", encoding="utf-8") as f:
            f.write(cfg)

    def run_transfer(
        self,
        payload_bytes,
        profile="loss",
        protocol="gbn",
        slow_ms=0,
        timeout=30.0,
        kill_receiver_after=None,
        tag="",  # CHANGED: unique filename prefix so consecutive runs never overwrite logs
    ):
        prefix = f"{tag}_" if tag else ""  # CHANGED: prefix trace/log filenames
        in_path = os.path.join(self.tmpdir, f"{prefix}fileSent")
        out_path = os.path.join(self.tmpdir, f"{prefix}fileRcvd")
        chan_log = os.path.join(self.tmpdir, f"{prefix}channel.log")
        send_log = os.path.join(self.tmpdir, f"{prefix}send.log")
        recv_log = os.path.join(self.tmpdir, f"{prefix}recv.log")

        with open(in_path, "wb") as f:
            f.write(payload_bytes)

        p_send = free_udp_port()
        p_recv = free_udp_port()
        while p_recv == p_send:
            p_recv = free_udp_port()

        chan_err = open(chan_log, "w", encoding="utf-8")
        chan_proc = subprocess.Popen(
            [sys.executable, "channel.py", "--profile", profile, "--ports", f"{p_send},{p_recv}"],
            cwd=self.tmpdir,
            stdout=subprocess.PIPE,
            stderr=chan_err,
            text=True,
        )

        recv_proc = None
        send_proc = None
        try:
            ready = 0
            deadline = time.monotonic() + 5.0
            while ready < 2 and time.monotonic() < deadline:
                line = chan_proc.stdout.readline()
                if "Listening on port" in line:
                    ready += 1
            self.assertEqual(ready, 2, "channel.py failed to start listening")

            recv_cmd = [
                sys.executable,
                "rdtReceiver.py",
                "--channel",
                str(p_recv),
                "--out",
                out_path,
                "--protocol",
                protocol,
                "--trace",
                recv_log,
            ]
            if slow_ms > 0:
                recv_cmd += ["--slow", str(slow_ms)]

            recv_proc = subprocess.Popen(
                recv_cmd, cwd=self.tmpdir, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            time.sleep(0.05)

            send_cmd = [
                sys.executable,
                "rdtSender.py",
                "--channel",
                str(p_send),
                "--in",
                in_path,
                "--protocol",
                protocol,
                "--trace",
                send_log,
            ]
            t0 = time.monotonic()
            send_proc = subprocess.Popen(
                send_cmd, cwd=self.tmpdir, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )

            if kill_receiver_after is not None:
                time.sleep(kill_receiver_after)
                recv_proc.kill()
                recv_proc.wait(timeout=2.0)
                _, send_err = send_proc.communicate(timeout=timeout)
                elapsed = time.monotonic() - t0
                return {
                    "send_rc": send_proc.returncode,
                    "recv_rc": recv_proc.returncode,
                    "send_err": send_err,
                    "elapsed": elapsed,
                    "send_log": send_log,
                    "recv_log": recv_log,
                    "chan_log": chan_log,
                    "out_path": out_path,
                }

            _, send_err = send_proc.communicate(timeout=timeout)
            _, recv_err = recv_proc.communicate(timeout=timeout)
            elapsed = time.monotonic() - t0
            return {
                "send_rc": send_proc.returncode,
                "recv_rc": recv_proc.returncode,
                "send_err": send_err,
                "recv_err": recv_err,
                "elapsed": elapsed,
                "send_log": send_log,
                "recv_log": recv_log,
                "chan_log": chan_log,
                "out_path": out_path,
            }
        finally:
            for p in (send_proc, recv_proc, chan_proc):
                if p is not None:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
                    for pipe in (p.stdout, p.stderr):
                        if pipe is not None:
                            pipe.close()
            chan_err.close()

    # =========================================================================
    # TASK 1: Segment format, checksum, validate, getNext, Stop-and-Wait (W=1)
    # =========================================================================
    def test_t1_checksum_and_validate(self):
        s = segment.RDTSegment(seqNum=7, flags=0x00, length=3, payload=b"abc")
        d = s.pack()
        self.assertEqual(len(d), 19)
        self.assertEqual(segment.checksum(d), 0)
        self.assertEqual(segment.RDTSegment.unpack(d).seqNum, 7)

        s_odd = segment.RDTSegment(seqNum=2, flags=0x00, length=5, payload=b"hello")
        self.assertEqual(segment.checksum(s_odd.pack()), 0)

        V = segment.RDTSegment.validate
        self.assertIsNone(V(d))

        bad = bytearray(d)
        bad[0] ^= 0x01
        self.assertEqual(V(bytes(bad)), "checksum")

        for bit in (0x04, 0x08, 0x10, 0x20, 0x40, 0x80):
            seg_bad_flag = segment.RDTSegment(seqNum=7, flags=bit, length=3, payload=b"abc").pack()
            self.assertEqual(V(seg_bad_flag), "flags")

        seg_bad_len = segment.RDTSegment(seqNum=7, flags=0x00, length=2, payload=b"abc").pack()
        self.assertEqual(V(seg_bad_len), "length")

        self.assertIn(V(d[:10]), ("checksum", "length"))

        for f in (0x00, 0x01, 0x02, 0x03):
            seg = segment.RDTSegment(seqNum=7, ackNum=4, flags=f, rcvWin=2)
            packed = seg.pack()
            self.assertIsNone(V(packed))
            back = segment.RDTSegment.unpack(packed)
            self.assertEqual(back.isAck, bool(f & 0x01))
            self.assertEqual(back.isFin, bool(f & 0x02))

    def test_t1_buffer_getNext(self):
        b = segment.RdtBuffer(4)
        self.assertEqual((b.freeSlots(), b.outstanding()), (4, 0))
        for i in range(3):
            self.assertTrue(b.putNext(segment.RDTSegment(seqNum=i, length=1, payload=bytes([i]))))
        self.assertEqual((b.freeSlots(), b.outstanding()), (1, 3))
        self.assertEqual(b.firstEmpty(), 3)
        self.assertEqual(b.get(1).seqNum, 1)
        self.assertEqual([b.getNext().seqNum for _ in range(3)], [0, 1, 2])
        self.assertEqual((b.freeSlots(), b.outstanding()), (4, 0))

        def delayed_put():
            time.sleep(0.25)
            b.putNext(segment.RDTSegment(seqNum=9, length=1, payload=b"z"))

        t = threading.Thread(target=delayed_put)
        t.start()
        t0 = time.monotonic()
        seg = b.getNext()
        waited = time.monotonic() - t0
        t.join()
        self.assertGreaterEqual(waited, 0.20)
        self.assertEqual(seg.seqNum, 9)

        b.close()
        self.assertIsNone(b.getNext())

    def test_t1_stop_and_wait_edge_cases(self):
        self.write_config(mss=100, window=1, rcv_buf=8, seq_bits=16)
        data = os.urandom(2050)
        res = self.run_transfer(data, profile="loss", protocol="gbn")
        self.assertEqual(res["send_rc"], 0, res.get("send_err"))
        self.assertEqual(res["recv_rc"], 0, res.get("recv_err"))
        self.assertEqual(read_bytes(res["out_path"]), data)
        delivers = [e for e in parse_trace(res["recv_log"]) if e["ev"] == "DELIVER"]
        self.assertEqual(len(delivers), 21)

        res_empty = self.run_transfer(b"", profile="loss", protocol="gbn")
        self.assertEqual(res_empty["send_rc"], 0)
        self.assertEqual(res_empty["recv_rc"], 0)
        self.assertEqual(read_bytes(res_empty["out_path"]), b"")

        self.write_config(mss=40, window=1, rcv_buf=8, seq_bits=16)
        data_40 = os.urandom(415)
        res_40 = self.run_transfer(data_40, profile="loss", protocol="gbn")
        self.assertEqual(res_40["send_rc"], 0)
        self.assertEqual(read_bytes(res_40["out_path"]), data_40)

        self.write_config(mss=100, window=1, rcv_buf=8, seq_bits=16)
        data_cor = os.urandom(3000)
        res_cor = self.run_transfer(data_cor, profile="corrupt", protocol="gbn")
        self.assertEqual(res_cor["send_rc"], 0)
        self.assertEqual(read_bytes(res_cor["out_path"]), data_cor)
        with open(res_cor["chan_log"], "r", encoding="utf-8") as f:
            chan_corrupt_d = sum(1 for line in f if line.startswith("d ") and "CORRUPT" in line)
        recv_corrupt = sum(1 for e in parse_trace(res_cor["recv_log"]) if e["ev"] == "CORRUPT")
        self.assertEqual(recv_corrupt, chan_corrupt_d)

        data_dup = os.urandom(2000)
        res_dup = self.run_transfer(data_dup, profile="dup", protocol="gbn")
        self.assertEqual(res_dup["send_rc"], 0)
        recv_dup_evs = parse_trace(res_dup["recv_log"])
        self.assertEqual(sum(1 for e in recv_dup_evs if e["ev"] == "DELIVER"), 20)
        self.assertGreater(sum(1 for e in recv_dup_evs if e["ev"] == "DROP"), 0)

    # =========================================================================
    # TASK 2: Go-Back-N sliding window & cumulative ACKs
    # =========================================================================
    def test_t2_gobackn_pipelining_and_window_bounds(self):
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=16)
        data = os.urandom(15000)
        res = self.run_transfer(data, profile="loss", protocol="gbn")
        self.assertEqual(res["send_rc"], 0, res.get("send_err"))
        self.assertEqual(res["recv_rc"], 0, res.get("recv_err"))
        self.assertEqual(read_bytes(res["out_path"]), data)

        send_evs = parse_trace(res["send_log"])
        highest_new_seq = -1                                                # CHANGED: track new transmissions vs retransmissions
        for e in send_evs:
            if e["ev"] == "SEND":
                seq = int(e["seq"])                                         # CHANGED
                base = int(e["base"])
                nxt = int(e["next"])
                win = int(e["win"])
                # Only check window admission on brand-new transmissions (retransmissions after
                # a timeout or window shrink may flush already-admitted [base, next) segments)
                if seq > highest_new_seq:                                   # CHANGED
                    highest_new_seq = seq                                   # CHANGED
                    if win > 0:
                        self.assertLessEqual(nxt - base, win, f"Window exceeded in trace: {e}")

        multi_retx_found = False
        for i, e in enumerate(send_evs):
            if e["ev"] == "TIMEOUT":
                span = int(e["next"]) - int(e["base"])
                if span > 1:
                    following_sends = [
                        int(send_evs[j]["seq"])
                        for j in range(i + 1, min(i + 1 + span, len(send_evs)))
                        if send_evs[j]["ev"] == "SEND"
                    ]
                    if len(following_sends) == span:
                        multi_retx_found = True
                        break
        self.assertTrue(multi_retx_found, "Expected GBN timeout to retransmit full [base, next) window")

        data_reord = os.urandom(5000)
        res_reord = self.run_transfer(data_reord, profile="reorder", protocol="gbn")
        self.assertEqual(res_reord["send_rc"], 0)
        self.assertEqual(read_bytes(res_reord["out_path"]), data_reord)

    # =========================================================================
    # TASK 3: Flow control & zero-window persist probe
    # =========================================================================
    def test_t3_flow_control_and_persist_probe(self):
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=16)
        data = os.urandom(2500)
        res = self.run_transfer(data, profile="loss", protocol="gbn", slow_ms=200, timeout=30.0)
        self.assertEqual(res["send_rc"], 0, res.get("send_err"))
        self.assertEqual(res["recv_rc"], 0, res.get("recv_err"))
        self.assertEqual(read_bytes(res["out_path"]), data)

        send_evs = parse_trace(res["send_log"])
        zero_wins = [e for e in send_evs if e["ev"] == "RECV" and int(e["win"]) == 0]
        self.assertGreater(len(zero_wins), 0, "Expected rcvWin to drop to 0 with --slow 200")

        self.write_config(mss=100, window=4, rcv_buf=1, seq_bits=16)
        data_small = os.urandom(800)
        res_buf1 = self.run_transfer(data_small, profile="clean", protocol="gbn", slow_ms=200, timeout=30.0)
        self.assertEqual(res_buf1["send_rc"], 0, res_buf1.get("send_err"))
        self.assertEqual(res_buf1["recv_rc"], 0, res_buf1.get("recv_err"))
        self.assertEqual(read_bytes(res_buf1["out_path"]), data_small)

    # =========================================================================
    # TASK 4: Graceful teardown across all profiles + dead receiver handling
    # =========================================================================
    def test_t4_graceful_teardown_and_dead_receiver(self):
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=16)
        data = os.urandom(3000)
        for prof in ("clean", "loss", "corrupt", "dup", "reorder", "hostile"):
            res = self.run_transfer(data, profile=prof, protocol="gbn", timeout=30.0)
            self.assertEqual(res["send_rc"], 0, f"Sender failed on {prof}: {res.get('send_err')}")
            self.assertEqual(res["recv_rc"], 0, f"Receiver failed on {prof}: {res.get('recv_err')}")
            self.assertEqual(read_bytes(res["out_path"]), data, f"File mismatch on {prof}")

        send_evs = parse_trace(res["send_log"])
        fin_sent = any(e["ev"] == "SEND" and e.get("flags") == "0x2" for e in send_evs)
        fin_ack_rcvd = any(e["ev"] == "RECV" and e.get("flags") == "0x3" for e in send_evs)
        self.assertTrue(fin_sent, "Sender never sent FIN (flags=0x2)")
        self.assertTrue(fin_ack_rcvd, "Sender never received FIN|ACK (flags=0x3)")

        big_data = os.urandom(50000)
        res_dead = self.run_transfer(
            big_data, profile="clean", protocol="gbn", timeout=15.0, kill_receiver_after=0.3
        )
        self.assertNotEqual(res_dead["send_rc"], 0, "Sender should exit non-zero when receiver dies")
        self.assertLess(res_dead["elapsed"], 10.0, "Sender hung too long after receiver died")

    # =========================================================================
    # TASK 5: Selective Repeat & sequence number wraparound
    # =========================================================================
    def test_t5_wraparound_helpers_and_buffer(self):
        orig_bits = config.SEQ_BITS
        orig_win = config.WINDOW
        try:
            config.SEQ_BITS = 3
            self.assertTrue(segment.inWindow(7, 6, 4))
            self.assertTrue(segment.inWindow(1, 6, 4))
            self.assertFalse(segment.inWindow(5, 6, 4))
            self.assertFalse(segment.inWindow(2, 6, 4))

            self.assertEqual(segment.windowLimit("gbn"), 7)
            self.assertEqual(segment.windowLimit("sr"), 4)

            config.WINDOW = 5
            self.assertEqual(segment.checkWindow("gbn"), 5)
            with self.assertRaises(SystemExit):
                segment.checkWindow("sr")
        finally:
            config.SEQ_BITS = orig_bits
            config.WINDOW = orig_win

        rb = segment.RdtBuffer(4)
        self.assertTrue(rb.putSeqNum(segment.RDTSegment(seqNum=2, payload=b"c"), 2))
        self.assertTrue(rb.putSeqNum(segment.RDTSegment(seqNum=1, payload=b"b"), 1))
        self.assertFalse(rb.putSeqNum(segment.RDTSegment(seqNum=2, payload=b"dup"), 2))
        self.assertFalse(rb.putSeqNum(segment.RDTSegment(seqNum=4, payload=b"oob"), 4))
        self.assertEqual(rb.firstEmpty(), 0)
        self.assertTrue(rb.putSeqNum(segment.RDTSegment(seqNum=0, payload=b"a"), 0))
        self.assertEqual(rb.firstEmpty(), 3)
        self.assertEqual([rb.getNext().payload for _ in range(3)], [b"a", b"b", b"c"])

        sb = segment.RdtBuffer(4)
        for i in range(4):
            sb.putNext(segment.RDTSegment(seqNum=i))
        self.assertTrue(sb.markAcked(2))
        self.assertEqual(sb.base, 0)
        self.assertTrue(sb.markAcked(1))
        self.assertEqual(sb.base, 0)
        self.assertTrue(sb.markAcked(0))
        self.assertEqual(sb.base, 3)
        self.assertFalse(sb.markAcked(0))

    def test_t5_selective_repeat_and_wraparound_transfers(self):
        # 1. Compare SR vs GBN transmission counts on --profile loss (200 segments, matching handout)
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=16)
        data = os.urandom(20000)
        res_gbn = self.run_transfer(data, profile="loss", protocol="gbn", timeout=45.0, tag="gbn")  # CHANGED: distinct tag="gbn"
        self.assertEqual(res_gbn["send_rc"], 0, res_gbn.get("send_err"))  # CHANGED: verify GBN succeeded
        self.assertEqual(res_gbn["recv_rc"], 0, res_gbn.get("recv_err"))

        res_sr = self.run_transfer(data, profile="loss", protocol="sr", timeout=45.0, tag="sr")  # CHANGED: distinct tag="sr"
        self.assertEqual(res_sr["send_rc"], 0, res_sr.get("send_err"))
        self.assertEqual(res_sr["recv_rc"], 0, res_sr.get("recv_err"))
        self.assertEqual(read_bytes(res_sr["out_path"]), data)

        gbn_sends = sum(1 for e in parse_trace(res_gbn["send_log"]) if e["ev"] == "SEND")
        sr_sends = sum(1 for e in parse_trace(res_sr["send_log"]) if e["ev"] == "SEND")
        self.assertLess(sr_sends, gbn_sends, f"Expected SR ({sr_sends}) < GBN ({gbn_sends}) sends")

        # Verify each SR TIMEOUT retransmits only that single segment
        sr_evs = parse_trace(res_sr["send_log"])
        for i, e in enumerate(sr_evs):
            if e["ev"] == "TIMEOUT":
                t_seq = e["seq"]
                next_sends = [x for x in sr_evs[i + 1 : i + 3] if x["ev"] == "SEND"]
                self.assertGreaterEqual(len(next_sends), 1)
                self.assertEqual(next_sends[0]["seq"], t_seq)

        # 2. Wraparound test: SEQ_BITS = 3, WINDOW = 4 (space = 8, wraps every 8 segments)
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=3)
        wrap_data = os.urandom(10000)
        for proto in ("gbn", "sr"):
            res_wrap = self.run_transfer(wrap_data, profile="hostile", protocol=proto, timeout=45.0)
            self.assertEqual(res_wrap["send_rc"], 0, f"{proto} wraparound sender failed: {res_wrap.get('send_err')}")
            self.assertEqual(res_wrap["recv_rc"], 0, f"{proto} wraparound receiver failed: {res_wrap.get('recv_err')}")
            self.assertEqual(read_bytes(res_wrap["out_path"]), wrap_data)
            delivers = [e for e in parse_trace(res_wrap["recv_log"]) if e["ev"] == "DELIVER"]
            self.assertEqual(len(delivers), 100)

        # 3. Handout stress check: SEQ_BITS = 4, 100 kB file over --profile hostile
        self.write_config(mss=100, window=4, rcv_buf=8, seq_bits=4)
        large_data = os.urandom(100000)  # 1000 segments -> wraps 62+ times in 4-bit space
        res_100k = self.run_transfer(large_data, profile="hostile", protocol="sr", timeout=90.0)
        self.assertEqual(res_100k["send_rc"], 0, res_100k.get("send_err"))
        self.assertEqual(res_100k["recv_rc"], 0, res_100k.get("recv_err"))
        self.assertEqual(read_bytes(res_100k["out_path"]), large_data)
        delivers_100k = [e for e in parse_trace(res_100k["recv_log"]) if e["ev"] == "DELIVER"]
        self.assertEqual(len(delivers_100k), 1000)

    # =========================================================================
    # BONUS B1: Congestion control (Slow Start, AIMD, Tahoe & Reno Fast Recovery)
    # =========================================================================
    def test_b1_congestion_control(self):
        # Set WINDOW=64 and RCV_BUF=64 so the channel link/queue binds rather than flow control
        self.write_config(mss=100, window=64, rcv_buf=64, seq_bits=16)
        data = os.urandom(40000)  # 400 segments
        res = self.run_transfer(data, profile="clean", protocol="gbn", timeout=45.0, tag="b1_clean")
        self.assertEqual(res["send_rc"], 0, res.get("send_err"))
        self.assertEqual(res["recv_rc"], 0, res.get("recv_err"))
        self.assertEqual(read_bytes(res["out_path"]), data)

        send_evs = [e for e in parse_trace(res["send_log"]) if e["ev"] == "SEND"]
        cwnds = [int(e["cwnd"]) for e in send_evs if "cwnd" in e]
        self.assertGreater(len(cwnds), 0, "Expected cwnd= field on SEND trace lines")
        self.assertEqual(cwnds[0], 1, "cwnd must start at 1")
        self.assertGreater(max(cwnds), 10, "cwnd should grow during slow start")
        self.assertLess(max(cwnds), 100, "cwnd must react before climbing uncontrollably")

        # Check that channel queue overflowed at least once when window=64
        with open(res["chan_log"], "r", encoding="utf-8") as f:
            chan_text = f.read()
        self.assertIn("queue full", chan_text, "Expected channel queue overflow at WINDOW=64")

        # Check TCP Reno fast retransmit & fast recovery on --profile loss
        res_loss = self.run_transfer(os.urandom(30000), profile="loss", protocol="gbn", timeout=45.0, tag="b1_loss")
        self.assertEqual(res_loss["send_rc"], 0, res_loss.get("send_err"))
        self.assertEqual(read_bytes(res_loss["out_path"]), read_bytes(os.path.join(self.tmpdir, "b1_loss_fileSent")))

        loss_evs = parse_trace(res_loss["send_log"])
        # Look for a retransmission where cwnd after fast recovery stays > 1 (distinguishes Reno from Tahoe)
        seen_seqs = set()
        reno_fast_retx = False
        for e in loss_evs:
            if e["ev"] == "SEND":
                seq = int(e["seq"])
                cwnd = int(e.get("cwnd", 1))
                if seq in seen_seqs and cwnd > 1:
                    reno_fast_retx = True
                    break
                seen_seqs.add(seq)
        self.assertTrue(reno_fast_retx, "Expected TCP Reno fast retransmit keeping cwnd > 1")


if __name__ == "__main__":
    unittest.main(verbosity=2)

