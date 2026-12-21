#!/usr/bin/env python3


import argparse
import logging
import re
import select
import socket
import sys
import threading
import time
import urllib.parse
from collections import deque
from pathlib import Path
import protocol
import ui
from overseer_client import OverseerClient, OverseerError

DEFAULT_DEPOT_NAME = "TheHungerPackets"
DEFAULT_TCP_PORT = 0                  # 0 = the OS picks a free port; it travels in the offer
DEFAULT_OVERSEER_URL = "http://172.30.0.1:8000"
BROADCAST_ADDRESS = "<broadcast>"     # Python's name for 255.255.255.255
OFFER_INTERVAL_SEC = 1.0
MIN_RIVAL_WAIT_SEC = 30.0             # the specification demands at least 30 seconds
PETITION_READ_TIMEOUT_SEC = 10.0      # a Terminal that stalls mid-petition is dropped
VERDICT_SEND_TIMEOUT_SEC = 10.0
LISTEN_BACKLOG = 64
MAX_ACTIVE_TERMINALS = 200            # protection against a flood of connections
ACCEPT_ERROR_PAUSE_SEC = 0.5
DEFAULT_HTTP_PORT = 80                # only used to find our own IP if the URL has no port
FALLBACK_LOCAL_IP = "127.0.0.1"
FAKE_RIVAL_NAME = "Roy Tomer"
WORST_PETITION_FILE = Path(__file__).resolve().parent / "worst-petition.txt"
FALLBACK_WORST_PETITION = "Food. Now. I did nothing today and plan to do even less tomorrow."
DEFAULT_CITIZEN_NAME = "Nameless citizen"
PREVIEW_CHARS = 50
LOG_FORMAT = "%(asctime)s [%(threadName)-16s] %(levelname)-7s %(message)s"
LOG_DATE_FORMAT = "%H:%M:%S"

log = logging.getLogger("depot")

# "petition 0" / "Petition 1" inside the Overseer's rationale -> the citizen's name
PETITION_REFERENCE = re.compile(r"\b[Pp]etition\s*([01])\b")


def personalize_rationale(rationale: str, names) -> str:
    """Replace "petition 0"/"petition 1" with the real citizen names (single pass)."""
    return PETITION_REFERENCE.sub(lambda match: names[int(match.group(1))], rationale)


def preview(text: str) -> str:
    """Short one-line preview of a petition for the log."""
    flat = " ".join(text.split())
    return flat if len(flat) <= PREVIEW_CHARS else flat[:PREVIEW_CHARS] + "..."


def is_connection_alive(conn) -> bool:
    """
    Did the Terminal hang up while it was waiting? select() with timeout 0 tells us
    whether the socket is readable without blocking. A readable socket whose peek
    returns b"" has been closed by the other side.
    """
    try:
        readable, _, _ = select.select([conn], [], [], 0)
        return not readable or conn.recv(1, socket.MSG_PEEK) != b""
    except OSError:
        return False


def load_fake_petition() -> str:
    """Read worst-petition.txt; fall back to a built-in petition if it is missing/invalid."""
    try:
        text = WORST_PETITION_FILE.read_text(encoding=protocol.TEXT_ENCODING).strip()
    except OSError:
        text = ""
    size = len(text.encode(protocol.TEXT_ENCODING))
    if not protocol.MIN_PETITION_BYTES <= size <= protocol.MAX_PETITION_BYTES:
        log.warning("%s missing or invalid - using the built-in fake petition", WORST_PETITION_FILE.name)
        return FALLBACK_WORST_PETITION
    return text



# Statistics for the Depot dashboard#
class DepotStats:
    """Counters shared by many threads, so every update holds a lock."""

    def __init__(self):
        self._lock = threading.Lock()
        self._started = time.monotonic()
        self.terminals_served = 0
        self.bad_petitions = 0
        self.pairs_judged = 0
        self.fake_rivals = 0
        self.overseer_failures = 0
        self.overseer_errors_survived = 0   # failed attempts that a later retry fixed
        self._total_overseer_sec = 0.0
        self._slowest_sec = 0.0

    def count(self, counter: str) -> None:
        with self._lock:
            setattr(self, counter, getattr(self, counter) + 1)

    def record_verdict(self, seconds: float, attempts: int) -> None:
        with self._lock:
            self.pairs_judged += 1
            self.overseer_errors_survived += attempts - 1
            self._total_overseer_sec += seconds
            self._slowest_sec = max(self._slowest_sec, seconds)

    def summary_lines(self):
        with self._lock:
            average = self._total_overseer_sec / self.pairs_judged if self.pairs_judged else 0.0
            uptime_min = (time.monotonic() - self._started) / 60
            return [
                f"Uptime: {uptime_min:.1f} min",
                f"Terminals served: {self.terminals_served}   bad petitions: {self.bad_petitions}",
                f"Pairs judged: {self.pairs_judged}   fake rivals: {self.fake_rivals}",
                f"Overseer errors survived: {self.overseer_errors_survived}   "
                f"verdicts lost (0xF): {self.overseer_failures}",
                f"Overseer time: average {average:.1f}s, slowest {self._slowest_sec:.1f}s",
            ]


# Pairing#

class Petitioner:
    """One petition waiting for a verdict. Its handler thread sleeps on `done`."""

    def __init__(self, name: str, text: str, conn=None, address=None):
        self.name = name
        self.text = text
        self.conn = conn            # None for the fake rival
        self.address = address
        self.result = None          # (result_code, rival_name, rationale) once judged
        self.done = threading.Event()

    def deliver(self, result_code: int, rival_name: str, rationale: str) -> None:
        """Store the verdict and wake up this petition's handler thread."""
        self.result = (result_code, rival_name, rationale)
        self.done.set()

    def __str__(self):
        where = "fake" if self.conn is None else self.address[0]
        return f"{self.name!r} ({where})"


class Matchmaker:
    """
    The shared waiting list. Handler threads call submit(), which returns once the
    petition has a verdict (or the Terminal is gone). Whoever completes a pair
    calls the Overseer from its own thread.
    """

    def __init__(self, overseer: OverseerClient, stats: DepotStats,
                 rival_wait_sec: float, fake_petition: str):
        self._overseer = overseer
        self._stats = stats
        self._rival_wait_sec = rival_wait_sec
        self._fake_petition = fake_petition
        self._lock = threading.Lock()
        self._waiting = deque()

    def submit(self, me: Petitioner) -> None:
        with self._lock:
            rival = self._pop_live_rival()
            if rival is None:
                self._waiting.append(me)

        if rival is not None: # a rival was waiting: judge now
            log.info("Paired %s with %s - asking the Overseer", rival, me)
            self._judge(rival, me) # first to arrive = petition 0
            return

        log.info("%s is waiting for a rival (up to %.0fs)", me, self._rival_wait_sec)
        if me.done.wait(self._rival_wait_sec):      # another thread paired and judged us
            return

        with self._lock:                            # timeout: are we still alone?
            still_alone = me in self._waiting
            if still_alone:
                self._waiting.remove(me)
        if not still_alone:                         # paired at the very last moment
            me.done.wait()                          # the pairing thread always delivers
            return
        if not is_connection_alive(me.conn):
            log.info("%s hung up while waiting - not bothering the Overseer", me)
            return
        self._stats.count("fake_rivals")
        fake = Petitioner(FAKE_RIVAL_NAME, self._fake_petition)
        log.info("No rival for %s - sending in fake rival %r", me, FAKE_RIVAL_NAME)
        self._judge(me, fake)

    def _pop_live_rival(self):
        """Caller holds the lock. Skip Terminals that disconnected while waiting."""
        while self._waiting:
            candidate = self._waiting.popleft()
            if is_connection_alive(candidate.conn):
                return candidate
            log.info("%s hung up while waiting - removed from the list", candidate)
            candidate.done.set()                    # wake its thread; result None = send nothing
        return None

    def _judge(self, first: Petitioner, second: Petitioner) -> None:
        """Ask the Overseer about one pair and deliver a verdict to both sides."""
        sides = ((first, second), (second, first))  # (me, rival) for petition 0 and 1
        try:
            winner, rationale, seconds, attempts = self._overseer.adjudicate(
                first.name, first.text, second.name, second.text)
        except OverseerError as err:
            log.error("No verdict for %s vs %s: %s", first, second, err)
            self._stats.count("overseer_failures")
            message = (f"The Overseer is silent ({err}). No ration was given to anyone "
                       f"this round - please petition again.")
            for me, rival in sides:
                me.deliver(protocol.RESULT_UNAVAILABLE, rival.name, message)
        else:
            rationale = personalize_rationale(rationale, (first.name, second.name))
            self._stats.record_verdict(seconds, attempts)
            log.info("Verdict after %.1fs (%d attempt(s)): %s wins", seconds, attempts, sides[winner][0])
            for index, (me, rival) in enumerate(sides):
                code = protocol.RESULT_GRANTED if index == winner else protocol.RESULT_DENIED
                me.deliver(code, rival.name, rationale)
            log.info("Dashboard | " + " | ".join(self._stats.summary_lines()[1:]))
        finally:                                    # never leave a Terminal waiting forever
            for me, rival in sides:
                if not me.done.is_set():
                    me.deliver(protocol.RESULT_UNAVAILABLE, rival.name, "Internal Depot error.")
# =========================================================================== #
# The Depot server                                                            #
# =========================================================================== #
class Depot:
    def __init__(self, name: str, tcp_port: int, overseer_url: str,
                 rival_wait_sec: float, broadcast_address: str):
        self.name = name
        self._broadcast_address = broadcast_address
        parsed = urllib.parse.urlparse(overseer_url)
        self._overseer_address = (parsed.hostname, parsed.port or DEFAULT_HTTP_PORT)
        self._overseer = OverseerClient(overseer_url)
        self._stats = DepotStats()
        self._matchmaker = Matchmaker(self._overseer, self._stats, rival_wait_sec, load_fake_petition())
        self._slots = threading.Semaphore(MAX_ACTIVE_TERMINALS)
        self._stop = threading.Event()
        self._server = self._open_tcp_server(tcp_port)
        self.tcp_port = self._server.getsockname()[1]   # the real port if we asked for 0

    @staticmethod
    def _open_tcp_server(port: int) -> socket.socket:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # quick restart
            server.bind(("", port))
            server.listen(LISTEN_BACKLOG)
        except OSError:
            server.close()
            raise
        return server

    def local_ip(self) -> str:
        """
        The IP address Terminals will see. connect() on a UDP socket sends nothing;
        it only asks the kernel which interface routes towards the Overseer.
        """
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.connect(self._overseer_address)
                return probe.getsockname()[0]
        except OSError:
            return FALLBACK_LOCAL_IP

    # ---- thread 1: offers ------------------------------------------------- #
    def _broadcast_offers(self) -> None:
        offer = protocol.encode_offer(self.tcp_port, self.name)
        target = (self._broadcast_address, protocol.OFFER_UDP_PORT)
        failing = False
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
            udp.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            while not self._stop.is_set():
                try:
                    udp.sendto(offer, target)
                    if failing:
                        log.info("Offers are going out again")
                    failing = False
                except OSError as err:
                    if not failing:                 # log once, not once per second
                        log.error("Cannot send offers: %s", err)
                    failing = True
                self._stop.wait(OFFER_INTERVAL_SEC)  # sleeps - no busy-waiting

    # ---- one thread per Terminal ----------------------------------------- #
    def _handle_terminal(self, conn: socket.socket, address) -> None:
        try:
            with conn:
                conn.settimeout(PETITION_READ_TIMEOUT_SEC)
                try:
                    citizen, text = protocol.read_petition(conn)
                except (protocol.ProtocolError, OSError) as err:  # OSError covers timeout/reset
                    log.warning("Dropped petition from %s:%d - %s", address[0], address[1], err)
                    self._stats.count("bad_petitions")
                    return
                citizen = citizen or DEFAULT_CITIZEN_NAME
                log.info("Petition from %r at %s: %s", citizen, address[0], preview(text))

                me = Petitioner(citizen, text, conn, address)
                self._matchmaker.submit(me)          # blocks this thread only
                if me.result is None:                # Terminal left before the verdict
                    return

                conn.settimeout(VERDICT_SEND_TIMEOUT_SEC)
                try:
                    conn.sendall(protocol.encode_verdict(*me.result))
                except OSError as err:
                    log.warning("Could not deliver verdict to %r: %s", citizen, err)
                    return
                self._stats.count("terminals_served")
                log.info("Verdict sent to %r: %s", citizen, protocol.RESULT_NAMES[me.result[0]])
        finally:
            self._slots.release()

    # ---- main thread: accept loop ---------------------------------------- #
    def serve_forever(self) -> None:
        ui.success(f"Depot started, listening on IP address {self.local_ip()} (TCP port {self.tcp_port})")
        if self._overseer.is_online():
            ui.success("The Overseer is online")
        else:
            ui.warn("The Overseer is not answering /health yet - will retry per petition")
        threading.Thread(target=self._broadcast_offers, name="offers", daemon=True).start()

        try:
            while True:
                try:
                    conn, address = self._server.accept()
                except OSError as err:               # e.g. too many open files
                    log.error("accept() failed: %s", err)
                    self._stop.wait(ACCEPT_ERROR_PAUSE_SEC)
                    continue
                if not self._slots.acquire(blocking=False):
                    log.warning("Too many Terminals - refusing %s", address[0])
                    conn.close()
                    continue
                threading.Thread(target=self._handle_terminal, args=(conn, address),
                                 name=f"term-{address[0]}:{address[1]}", daemon=True).start()
        finally:
            self._stop.set()
            self._server.close()

    def print_dashboard(self) -> None:
        ui.box(f"DEPOT {self.name} - DASHBOARD", self._stats.summary_lines(), ui.CYAN)


def parse_args():
    parser = argparse.ArgumentParser(description="Ration Depot (server)")
    parser.add_argument("--name", default=DEFAULT_DEPOT_NAME, help="Depot name sent in offers")
    parser.add_argument("--port", type=int, default=DEFAULT_TCP_PORT, help="TCP port (0 = any)")
    parser.add_argument("--overseer", default=DEFAULT_OVERSEER_URL, help="Overseer base URL")
    parser.add_argument("--rival-wait", type=float, default=MIN_RIVAL_WAIT_SEC,
                        help=f"seconds to wait for a rival (>= {MIN_RIVAL_WAIT_SEC:.0f})")
    parser.add_argument("--broadcast", default=BROADCAST_ADDRESS, help="broadcast address for offers")
    parser.add_argument("--verbose", action="store_true", help="debug logging")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format=LOG_FORMAT, datefmt=LOG_DATE_FORMAT)
    ui.banner(f"DEPOT {args.name}")
    rival_wait = args.rival_wait
    if rival_wait < MIN_RIVAL_WAIT_SEC:
        ui.warn(f"--rival-wait must be at least {MIN_RIVAL_WAIT_SEC:.0f}s - using the minimum")
        rival_wait = MIN_RIVAL_WAIT_SEC

    try:
        depot = Depot(args.name, args.port, args.overseer, rival_wait, args.broadcast)
    except OSError as err:
        ui.error(f"Cannot open TCP port {args.port}: {err}")
        return 1
    try:
        depot.serve_forever()
    except KeyboardInterrupt:
        print()
        ui.info("Depot stopped by the operator.")
    finally:
        depot.print_dashboard()
    return 0


if __name__ == "__main__":
    sys.exit(main())
