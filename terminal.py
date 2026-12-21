#!/usr/bin/env python3
"""
terminal.py - The citizen's Terminal (client).

State machine:
    STARTUP  -> ask for a citizen name and a petition
    LOOKING  -> listen for a Depot offer on UDP port 13137
    WAITING  -> connect over TCP, send the petition, wait for the verdict
After a verdict we go back to STARTUP; after a failure we go back to LOOKING
with the same petition. Ctrl+C quits and shows the statistics.

Usage:  python3 terminal.py [--name NAME] [--petition TEXT]
"""

import argparse
import enum
import socket
import sys
import time
from dataclasses import dataclass

import protocol
import ui

# =========================================================================== #
# Configuration                                                               #
# =========================================================================== #
OFFER_RECV_BUFFER = 2048
LISTEN_TICK_SEC = 1.0              # recvfrom() timeout, so we can show progress
LISTEN_STATUS_EVERY_SEC = 5.0
TCP_CONNECT_TIMEOUT_SEC = 5.0
VERDICT_TIMEOUT_SEC = 300.0        # rival wait (>= 30s) + slow Overseer + its retries
BAD_DEPOT_COOLDOWN_SEC = 15.0      # ignore a Depot that just failed us for a while
VERDICT_SUSPENSE_SEC = 1.5
HISTORY_PREVIEW_CHARS = 45


# =========================================================================== #
# Network layer - no printing here, only return values and exceptions         #
# =========================================================================== #
@dataclass(frozen=True)
class Offer:
    ip: str
    port: int
    depot_name: str

    @property
    def address(self):
        return self.ip, self.port


@dataclass(frozen=True)
class Verdict:
    result: int
    rival_name: str
    rationale: str
    seconds: float


class DepotFinder:
    """Listens for Depot offers and remembers Depots that recently failed us."""

    def __init__(self):
        self._cooldown_until = {}      # (ip, port) -> time.monotonic() deadline
        self.invalid_offers = 0

    def mark_bad(self, offer: Offer) -> None:
        self._cooldown_until[offer.address] = time.monotonic() + BAD_DEPOT_COOLDOWN_SEC

    def _is_cooling_down(self, offer: Offer) -> bool:
        return time.monotonic() < self._cooldown_until.get(offer.address, 0.0)

    @staticmethod
    def _open_listener() -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if hasattr(socket, "SO_REUSEPORT"):      # lets two Terminals share port 13137
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            sock.bind(("", protocol.OFFER_UDP_PORT))
            sock.settimeout(LISTEN_TICK_SEC)
        except OSError:
            sock.close()
            raise
        return sock

    def wait_for_offer(self, on_tick=None) -> Offer:
        """
        Block until a valid offer arrives and return it. Invalid packets (wrong cookie,
        type, length - other teams' noise) are counted and ignored. on_tick(elapsed)
        is called about once a second so the UI can show progress.
        """
        with self._open_listener() as sock:
            started = time.monotonic()
            while True:
                try:
                    data, (sender_ip, _) = sock.recvfrom(OFFER_RECV_BUFFER)
                except socket.timeout:               # blocking wait, not busy-waiting
                    if on_tick:
                        on_tick(time.monotonic() - started)
                    continue
                try:
                    port, name = protocol.decode_offer(data)
                except protocol.ProtocolError:
                    self.invalid_offers += 1
                    continue
                offer = Offer(sender_ip, port, name or "(unnamed)")
                if not self._is_cooling_down(offer):
                    return offer


def request_verdict(offer: Offer, citizen: str, petition: str) -> Verdict:
    """Connect to the Depot, send the petition and wait for the verdict packet."""
    started = time.monotonic()
    with socket.create_connection(offer.address, timeout=TCP_CONNECT_TIMEOUT_SEC) as sock:
        sock.settimeout(VERDICT_TIMEOUT_SEC)
        sock.sendall(protocol.encode_petition(citizen, petition))
        result, rival, rationale = protocol.read_verdict(sock)
    return Verdict(result, rival, rationale, time.monotonic() - started)


# =========================================================================== #
# Application layer - statistics, petition composer, state machine, UI        #
# =========================================================================== #
class State(enum.Enum):
    STARTUP = "startup"
    LOOKING = "looking for a Depot"
    WAITING = "waiting for a verdict"


class TerminalStats:
    def __init__(self):
        self.won = self.lost = self.unavailable = self.failures = 0
        self.wait_times = []
        self.harshest = ""             # the longest rationale that denied us

    def record(self, verdict: Verdict) -> None:
        self.wait_times.append(verdict.seconds)
        if verdict.result == protocol.RESULT_GRANTED:
            self.won += 1
        elif verdict.result == protocol.RESULT_DENIED:
            self.lost += 1
            if len(verdict.rationale) > len(self.harshest):
                self.harshest = verdict.rationale
        else:
            self.unavailable += 1

    def summary_lines(self):
        judged = self.won + self.lost
        lines = [
            f"Rations won: {self.won} of {judged + self.unavailable}",
            f"Win rate: {100 * self.won / judged:.0f}%" if judged else "Win rate: -",
            f"Overseer unavailable: {self.unavailable}   network failures: {self.failures}",
        ]
        if self.wait_times:
            average = sum(self.wait_times) / len(self.wait_times)
            lines.append(f"Waiting time: average {average:.1f}s, fastest {min(self.wait_times):.1f}s, "
                         f"slowest {max(self.wait_times):.1f}s")
        if self.harshest:
            lines.append(f"Harshest rationale so far: “{self.harshest}”")
        return lines


class PetitionComposer:
    """Helps the citizen write a petition: byte counter, history, reuse of winners."""

    def __init__(self):
        self.history = {}              # petition text -> [wins, losses], insertion ordered

    def record(self, text: str, won: bool) -> None:
        score = self.history.setdefault(text, [0, 0])
        score[0 if won else 1] += 1

    def _pick_from_history(self):
        texts = list(self.history)
        for number, text in enumerate(texts, start=1):
            wins, losses = self.history[text]
            short = text if len(text) <= HISTORY_PREVIEW_CHARS else text[:HISTORY_PREVIEW_CHARS] + "..."
            ui.status(f"{number}. [{wins}W/{losses}L] {short}")
        choice = ui.ask("Number to reuse (Enter = cancel): ")
        if choice.isdigit() and 1 <= int(choice) <= len(texts):
            return texts[int(choice) - 1]
        return None

    def compose(self, preset=None) -> str:
        """Ask until we have a valid petition (1..1024 UTF-8 bytes)."""
        while True:
            if preset:
                text, preset = preset, None
            else:
                hint = " (Enter = reuse last, /h = history)" if self.history else ""
                text = ui.ask(f"Petition{hint}: ")
                if not text and self.history:
                    text = list(self.history)[-1]
                elif text == "/h" and self.history:
                    text = self._pick_from_history()
                    if text is None:
                        continue
            size = len(text.encode(protocol.TEXT_ENCODING))
            if size < protocol.MIN_PETITION_BYTES:
                ui.warn("A petition cannot be empty.")
            elif size > protocol.MAX_PETITION_BYTES:
                ui.warn(f"Too long: {size}/{protocol.MAX_PETITION_BYTES} bytes - "
                        f"cut {size - protocol.MAX_PETITION_BYTES} bytes.")
            else:
                ui.status(f"Petition size: {size}/{protocol.MAX_PETITION_BYTES} bytes")
                return text


# result code -> (headline, color)
VERDICT_LOOK = {
    protocol.RESULT_GRANTED: ("RATION GRANTED - YOU EAT TONIGHT", ui.GREEN),
    protocol.RESULT_DENIED: ("RATION DENIED - YOU GO HUNGRY", ui.RED),
    protocol.RESULT_UNAVAILABLE: ("THE OVERSEER IS UNAVAILABLE", ui.YELLOW),
}


class TerminalApp:
    def __init__(self, citizen=None, petition=None):
        self.finder = DepotFinder()
        self.stats = TerminalStats()
        self.composer = PetitionComposer()
        self.citizen = None
        self._preset_citizen = citizen     # command-line values are used in the first round
        self._preset_petition = petition
        self.petition = None
        self.offer = None

    # ---- STARTUP ----------------------------------------------------------- #
    def _startup(self) -> None:
        name, self._preset_citizen = self._preset_citizen, None
        while not name:
            prompt = f"Citizen name [{self.citizen}]: " if self.citizen else "Citizen name: "
            name = ui.ask(prompt, default=self.citizen)
        if len(name.encode(protocol.TEXT_ENCODING)) > protocol.NAME_FIELD_SIZE:
            ui.warn(f"Names are limited to {protocol.NAME_FIELD_SIZE} bytes - yours will be truncated.")
        self.citizen = name
        self.petition = self.composer.compose(self._preset_petition)
        self._preset_petition = None

    # ---- LOOKING ----------------------------------------------------------- #
    def _look_for_depot(self) -> None:
        ui.info("Terminal started, listening for offers...")
        next_report = LISTEN_STATUS_EVERY_SEC

        def on_tick(elapsed: float) -> None:
            nonlocal next_report
            if elapsed >= next_report:
                ui.status(f"still listening for offers ({elapsed:.0f}s)")
                next_report += LISTEN_STATUS_EVERY_SEC

        self.offer = self.finder.wait_for_offer(on_tick)
        ui.success(f"Received offer from Depot {self.offer.depot_name} at {self.offer.ip}")

    # ---- WAITING ----------------------------------------------------------- #
    def _wait_for_verdict(self) -> bool:
        """Return True when a verdict arrived, False when something failed."""
        name, (ip, port) = self.offer.depot_name, self.offer.address
        ui.status(f"Connecting to {name} at {ip}:{port} and sending the petition...")
        ui.status("Waiting for a rival and for the Overseer. This can take a minute.")
        try:
            verdict = request_verdict(self.offer, self.citizen, self.petition)
        except (OSError, protocol.ProtocolError) as err:   # refused, timeout, reset, garbage
            self.stats.failures += 1
            self.finder.mark_bad(self.offer)
            ui.error(f"Depot {name} failed: {type(err).__name__}: {err}")
            ui.info("Looking for another Depot with the same petition...")
            return False

        self.stats.record(verdict)
        if verdict.result != protocol.RESULT_UNAVAILABLE:
            self.composer.record(self.petition, verdict.result == protocol.RESULT_GRANTED)
        headline, color = VERDICT_LOOK[verdict.result]
        details = [f"Citizen: {self.citizen}", f"Rival: {verdict.rival_name}",
                   f"Depot: {name}", f"Verdict took {verdict.seconds:.1f}s"]
        ui.show_verdict(headline, details, verdict.rationale, color, VERDICT_SUSPENSE_SEC)
        ui.box("YOUR STATISTICS", self.stats.summary_lines(), ui.BLUE)
        return True

    # ---- the state machine ------------------------------------------------- #
    def run(self) -> None:
        ui.banner("CITIZEN TERMINAL")
        state = State.STARTUP
        try:
            while True:
                if state is State.STARTUP:
                    self._startup()
                    state = State.LOOKING
                elif state is State.LOOKING:
                    self._look_for_depot()
                    state = State.WAITING
                else:
                    state = State.STARTUP if self._wait_for_verdict() else State.LOOKING
        except (KeyboardInterrupt, EOFError):
            print()
            ui.box("FINAL STATISTICS", self.stats.summary_lines(), ui.BLUE)
            ui.info("Terminal stopped. Stay hungry, stay alive.")
        except OSError as err:              # e.g. cannot bind UDP port 13137
            ui.error(f"Network error: {err}")
            sys.exit(1)


def parse_args():
    parser = argparse.ArgumentParser(description="Citizen Terminal (client)")
    parser.add_argument("--name", help="citizen name for the first petition")
    parser.add_argument("--petition", help="text of the first petition")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    TerminalApp(arguments.name, arguments.petition).run()
