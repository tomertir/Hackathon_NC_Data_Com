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

DEFAULT_DEPOT_NAME = "TheLastBytes"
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



if __name__ == "__main__":
    sys.exit(main())
