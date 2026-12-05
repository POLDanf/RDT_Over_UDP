# Name: <your full name> (<your student number>), Andrew Ng (301456466)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
        self.sock = sock
        self.channelAddr = channelAddr
        self.protocol = protocol
        winSize = segment.checkWindow(protocol)
        self.window = segment.RdtBuffer(winSize)
        self.lock = threading.Lock()
        self.deadline = None
        self.running = False
        self.nextIdx = 0
        self.network_thread = None
        self.rcvWindow = config.WINDOW
        self.timeout = 0
        self.failed = None
        self.maxRetries = 10

        self.cwnd = 1
        self.ssthresh = winSize
        self.dupAckCount = 0
        self.lastAckNum = None
        # causes error in task 2 and task 5 tests for setting effective window to the bonus task even if proto == 'sr'
        # self.window.setLimit(min(self.window.size, self.rcvWindow, int(self.cwnd)))
        if self.protocol == "gbn":
            self.window.setLimit(min(self.window.size, self.rcvWindow, max(1, int(self.cwnd))))

    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """
        # setting socket timeout to 5ms
        self.sock.settimeout(0.005)
        # allows network thread to continue executing
        self.running = True

        def network():
            # continuously check for incoming packets and expired timers
            while (True):
                # acquires lock before accessing shared variables
                with self.lock:
                    # Checks whether sender has been stopped
                    if not self.running:
                        break
                try: 
                    raw, addr = self.sock.recvfrom(4096)
                # timeout error
                except TimeoutError:
                    raw = None
                # for BlockingIOErrors, Socket closed, ConnectionResetErrors, MSG too long, sys interrupts, etc...
                except OSError:
                    break

                # only if something was actually received
                if (raw is not None):
                    # checks and validates received packet -> checksum, lengths, flags
                    error = RDTSegment.validate(raw)
                    # error found
                    if (error is not None):
                        # packet identifier set to -1
                        ident = -1
                        # received packet atleast as large as expected header
                        if (len(raw) >= segment.HEADER_LEN):
                            # attempst unpack bad packet information
                            bad = RDTSegment.unpack(raw)
                            # determine which number to use for identifying invalid packet
                            if(bad.isAck):
                                ident = bad.ackNum
                            else:
                                ident = bad.seqNum
                        if (error == "checksum"):
                            # debuffing trace function for corruptions and etc...
                            segment.traceCorrupt(ident)
                        else:
                            segment.traceDrop(ident, error)
                    else:
                        # if no error is found
                        # convert raw bytes in RDTSegment
                        # access fields isAck, ackNum, seqNum, rcvWin
                        pkt = RDTSegment.unpack(raw)
                        # if received packet is an acknowledgement
                        # sender only needs to process Acks in this section
                        if (pkt.isAck):
                            # read current window state
                            # acquire buffer condition lock
                            # Retrieves base: oldest unacknowledged segment
                            # nxt: next segment index
                            with self.window.cv:
                                base = self.window.base
                                nxt = self.window.next
                            out = nxt - base
                            with self.lock:
                                self.rcvWindow = pkt.rcvWin
                                if self.protocol == "gbn":
                                    cwndInt = max(1, int(self.cwnd))
                                    win = min(self.window.size, self.rcvWindow, cwndInt)
                                else:
                                    cwndInt = None
                                    win = min(self.window.size, self.rcvWindow)
                            self.window.setLimit(win)
                            
                            segment.traceRecv(pkt, base, nxt, win, cwnd=cwndInt)
                            #if (nxt > base and pkt.ackNum == segment.mask(base)):
                            #    self.window.getNext()
                            #    with self.lock:
                            #        self.deadline = None

                            # check if ACK is valid
                            # out > 0: theres outstanding segments -> otherwise there is nothing to acknowledge
                            # segment.inWindow(): ACK number must fall within current range of outstanding sequence number
                            # segment.mask(base): convert internal buffer index into actual sequence number
                            # prevent sender from processing ACKs that do not correspond to outstanding segments
                            if (out > 0) and (segment.inWindow(pkt.ackNum, segment.mask(base), out)):
                                # convert ack number into internal index
                                offset = (pkt.ackNum - segment.mask(base)) % segment.space()
                                ackIdx = base + offset                             
                                if self.protocol == "gbn":
                                    newAck = ackIdx - base + 1;
                                    # mark acked for all segments within the range -> cummulative 
                                    for idx in range(base, ackIdx + 1):
                                        self.window.markAcked(idx)
                                    # check if base has advanced
                                    with self.window.cv:
                                        newBase = self.window.base
                                        newNext = self.window.next
                                    with self.lock:
                                        # reset the dup ack tracking process when forward progress is made
                                        self.dupAckCount = 0
                                        self.lastAckNum = pkt.ackNum
                                        # update cwnd once for every new ack segment either by slow start or congestion avoidance
                                        for _ in range(newAck):
                                            if self.cwnd < self.ssthresh:
                                                self.cwnd += 1
                                            else:
                                                self.cwnd += 1/self.cwnd

                                            cwndInt = max(1, int(self.cwnd))
                                            win = min(self.window.size, self.rcvWindow, cwndInt)


                                        # reset self.timeout whenever base advances
                                        if newBase > base:
                                            self.timeout = 0
                                        # Every segment has now been acknowledged, so the window is completely empty
                                        if newBase == newNext:
                                            self.deadline = None
                                        # at least one segment was acknowledged (base moved forward), and there are still unacknowledged segments sitting in the window. -> timer must be restarted to give the new oldest unacknowledged segment a full interval before it times out
                                        elif newBase > base:
                                            self.deadline = time.monotonic() + config.RTO_INIT
                                    self.window.setLimit(win)
                                else:
                                    seg = self.window.get(ackIdx)
                                    if seg is not None: 
                                        with self.lock:
                                            seg.deadline = None
                                    self.window.markAcked(ackIdx)
                                    with self.window.cv:
                                        newBase = self.window.base
                                    if newBase > base:
                                        with self.lock:
                                            self.timeout = 0
                            # checks for dup acks for the last ordered segment
                            elif (out > 0) and (self.protocol == "gbn") and (base > 0) and (pkt.ackNum == segment.mask(base-1)):
                                fastRet = False
                                with self.lock:
                                    if self.lastAckNum == pkt.ackNum:
                                        self.dupAckCount+=1
                                    else:
                                        self.lastAckNum = pkt.ackNum
                                        self.dupAckCount = 1
                                    # 3rd dup ack == packet loss before rto expires
                                    if self.dupAckCount == 3:
                                        self.ssthresh = max(2, self.cwnd/2)
                                        self.cwnd = self.ssthresh
                                        fastRet = True
                                        self.deadline = time.monotonic() + config.RTO_INIT
                                    cwndInt = max(1, int(self.cwnd))
                                    win = min(self.window.size, self.rcvWindow, cwndInt)


                                self.window.setLimit(win)
                                if fastRet:
                                    seg = self.window.get(base)
                                    if seg is not None:
                                        self.sock.sendto(seg.pack(), self.channelAddr)
                                        segment.traceSend(seg, base, nxt, win, cwnd=cwndInt)
                
                # whole window retransmission timer check                        
                if self.protocol == "sr":
                    # selective repeat maintain independent timer on each in-flight segment
                    # scan [base, next) and retransmit only certain segments if their deadlines have expired.
                    with self.window.cv:
                        base = self.window.base
                        nxt = self.window.next
                    for idx in range(base, nxt):
                        seg = self.window.get(idx)
                        # skip slots that have already slid out or been acknowledged
                        if seg is None or seg.acked:
                            continue
                        expired = False
                        win = 0
                        with self.lock:
                            if seg.deadline is not None and time.monotonic() >= seg.deadline:
                                # restart segment timer and count the timeout
                                seg.deadline = time.monotonic() + config.RTO_INIT
                                expired = True
                                if idx == base:
                                    self.timeout += 1
                                    if self.timeout >= self.maxRetries:
                                        self.failed = "max retries exceeded"
                                        self.running = False
                                        self.window.close()
                                        break
                                cwndInt = None
                                win = min(self.window.size, self.rcvWindow)
                        if expired:
                            # emit traceTimeout and retransmit only this single expired segment
                            segment.traceTimeout(seg.seqNum, base, nxt)
                            self.sock.sendto(seg.pack(), self.channelAddr)
                            segment.traceSend(seg, base, nxt, win)
                else:
                    # check expired timers
                    timedOut = False
                    with self.lock:
                        # Checks: A timer is currently active
                        # current time has reached or passed its deadline
                        if (self.deadline is not None and time.monotonic() >= self.deadline):
                            # restart timer by setting new deadline
                            self.deadline = time.monotonic() + config.RTO_INIT
                            # indicate retransmission is required
                            timedOut = True
                    # if retransmission is required
                    if(timedOut):
                        # read current sending window
                        with self.window.cv:
                            base = self.window.base
                            nxt = self.window.next
                        # checks for outstanding segments
                        if (base < nxt):
                            with self.lock:
                                # count consecutive timeouts without forward progress
                                self.timeout += 1
                                # Give up after a certain number of retries rather than hang forever (for when receiver crashes or the final FIN|ACK is repeatedly lost)
                                if self.timeout >= self.maxRetries:
                                    # record failure reason so main can print and exit
                                    self.failed = "max retries exceeded"
                                    # stop network thread loop and close shared buffer
                                    self.running = False
                                    self.window.close()
                                    break
                                # go back to slow start
                                self.ssthresh = max(2, self.cwnd/2)
                                self.cwnd = 1
                                self.dupAckCount = 0

                                cwndInt = max(1, int(self.cwnd))
                                win = min(self.window.size, self.rcvWindow, cwndInt)

                            self.window.setLimit(win)
                            # record timeout occurance: passes seq number of oldest outstanding segment, internal base index, next index
                            segment.traceTimeout(segment.mask(base), base, nxt)
                            # for every outstanding segment
                            for idx in range(base, nxt):
                                # retrieve segment at specified internal index
                                seg = self.window.get(idx)
                                if (seg is not None):
                                    # retransmit segment
                                    self.sock.sendto(seg.pack(), self.channelAddr)
                                    segment.traceSend(seg, base, nxt, win, cwnd=cwndInt)
        # create and start new thread: 
        # daemon = True: will not prevent program from exiting if the meain thread finishes
        self.network_thread = threading.Thread(target=network, daemon=True)
        self.network_thread.start()
        
                            
    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """
        # create new segment
        # segment.mask(self.nextIdx): convert internal index into seq number
        seg = RDTSegment(seqNum=segment.mask(self.nextIdx), payload=payload)
        self.nextIdx += 1

        # Wait to admit the segment into the sending window
        # Uses PERSIST timeout instead of blocking forever so the sender can send a zero-window probe if the receiver's window-update ACK was lost
        while not self.window.putNext(seg, timeout=config.PERSIST):
            with self.window.cv: 
                if self.window.closed:
                    return False
                # check that no unacknowledged segments are still inflight
                nothingOutstanding = (self.window.outstanding() == 0)
            with self.lock:
                # confirm that block is caused by the receiver advertising win=0
                zeroWindow = (self.rcvWindow == 0)
            # if the window is closed and nothing is in flight to trigger an ACK, force this one segmentinto the buffer as a zero-window probe
            # a zero window probe is a single segment that the sender deliberately transmits even after the receiver has advertised a receive window of 0, in order to check whether buffer space has reopened on the receiver
            if zeroWindow and nothingOutstanding:
                if not self.window.putNext(seg, force=True):
                    return False
                break

        with self.window.cv:
            base = self.window.base
            nxt = self.window.next
        with self.lock:
            if self.protocol == "gbn":
                cwndInt = max(1, int(self.cwnd))
                win = max(nxt-base, min(self.window.size, self.rcvWindow, cwndInt))
            else:
                cwndInt = None
                win = max(nxt-base, min(self.window.size, self.rcvWindow))

            if self.deadline is None:
                # set retransmission deadline
                self.deadline = time.monotonic() + config.RTO_INIT
            seg.deadline = time.monotonic() + config.RTO_INIT
            # send segment to receiver
            self.sock.sendto(seg.pack(), self.channelAddr)
            # segment.traceSend(seg, base, nxt, win) # before the bonus
            segment.traceSend(seg, base, nxt, win, cwnd=cwndInt)
        return True

    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """
        # drain all in flight data segments
        # ensure every data segment has been received and acknowledged before sending FIN, so the receiver never terminates early with missing data
        with self.window.cv:
            if self.window.closed:
                with self.lock:
                    self.running = False
                return False
            drain = self.window.cv.wait_for(lambda: self.window.outstanding() == 0 or self.window.closed, timeout=max(30.0, 100 * config.RTO_INIT))
        if not drain or self.window.closed:
            with self.lock:
                self.running = False
            return False

        # build and enqueue the FIN segment (consumes the next sequence number)
        # sending a FIN consuming the next sequence number
        # Putting it into self.window lets the network thread's existing timer loop retransmit it if lost
        finseg = RDTSegment(seqNum=segment.mask(self.nextIdx), flags= segment.FLAG_FIN)
        self.nextIdx += 1
        # admit FIN into sending window
        # if receiver's last ACK advertised rcvWin == 0, wait PERSIST seconds and force FIN through as a probe
        while not self.window.putNext(finseg, timeout = config.PERSIST):
            with self.window.cv:
                if self.window.closed:
                    with self.lock:
                        self.running = False
                    return False
                nothingOutstanding = (self.window.outstanding() == 0)
            with self.lock: 
                zeroWindow = (self.rcvWindow == 0)
            if zeroWindow and nothingOutstanding:
                if not self.window.putNext(finseg, force = True):
                    with self.lock: 
                        self.running = False
                    return False
                break
        # update window bounds, arm retransmission timer ifneeded and send FIN
        with self.window.cv:
            base = self.window.base
            nxt = self.window.next
        with self.lock:
            if self.protocol == "gbn":
                cwndInt = max(1, int(self.cwnd))
                win = max(nxt - base, min(self.window.size, self.rcvWindow, cwndInt))
            else:
                cwndInt = None
                win = max(nxt - base, min(self.window.size, self.rcvWindow))

            if self.deadline is None:
                self.deadline = time.monotonic() + config.RTO_INIT
            finseg.deadline = time.monotonic() + config.RTO_INIT
            self.sock.sendto(finseg.pack(), self.channelAddr)
            segment.traceSend(finseg, base, nxt, win, cwnd=cwndInt)

        # wait for FIN|ACK and shut down cleanly
        # wait a bounded time for the receiver's FIN|ACK, then stop the network thread
        maxWait = (self.maxRetries + 1) * config.RTO_INIT
        with self.window.cv:
            acked = self.window.cv.wait_for(lambda: self.window.outstanding() == 0 or self.window.closed, timeout=maxWait)
        with self.lock:
            self.running = False
        if self.network_thread is not None:
            self.network_thread.join(timeout=0.2)
        # return True only if FIN was acknowledged
        return bool(acked) and not self.window.closed


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
