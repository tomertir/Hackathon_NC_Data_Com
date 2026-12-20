"""
protocol.py - The wire protocol shared by every Terminal and every Depot.

Three packet types travel on the network (all numbers big-endian, all text UTF-8):

    Offer     Depot -> Terminal   UDP broadcast to port 13137, once a second
    Petition  Terminal -> Depot   TCP
    Verdict   Depot -> Terminal   TCP

Every packet starts with the magic cookie 0xabcddcba; a packet without it is rejected.

This module only turns Python values into bytes and back. It never prints anything,
so both the Depot and the Terminal use it without mixing network code and UI code.
"""

import struct

# --------------------------------------------------------------------------- #
# Protocol constants - defined once, used everywhere                          #
# --------------------------------------------------------------------------- #
MAGIC_COOKIE = 0xABCDDCBA

MSG_TYPE_OFFER = 0x2
MSG_TYPE_PETITION = 0x3
MSG_TYPE_VERDICT = 0x4

RESULT_DENIED = 0x0
RESULT_GRANTED = 0x1
RESULT_UNAVAILABLE = 0xF
RESULT_NAMES = {
    RESULT_DENIED: "DENIED",
    RESULT_GRANTED: "GRANTED",
    RESULT_UNAVAILABLE: "OVERSEER UNAVAILABLE",
}

OFFER_UDP_PORT = 13137          # hard-coded by the specification
NAME_FIELD_SIZE = 32            # citizen / depot / rival names are fixed 32-byte fields
MIN_PETITION_BYTES = 1
MAX_PETITION_BYTES = 1024
MAX_RATIONALE_BYTES = 0xFFFF    # the rationale length field is only 2 bytes
TEXT_ENCODING = "utf-8"

# struct formats. "!" = network byte order (big-endian) with no padding.
#   I = 4-byte unsigned int, B = 1 byte, H = 2-byte unsigned int, 32s = 32 raw bytes
OFFER_FORMAT = f"!IBH{NAME_FIELD_SIZE}s"            # cookie, type, TCP port, depot name
PETITION_HEADER_FORMAT = f"!IB{NAME_FIELD_SIZE}sH"  # cookie, type, citizen name, text length
VERDICT_HEADER_FORMAT = f"!IBB{NAME_FIELD_SIZE}sH"  # cookie, type, result, rival, length

OFFER_SIZE = struct.calcsize(OFFER_FORMAT)                       # 39 bytes
PETITION_HEADER_SIZE = struct.calcsize(PETITION_HEADER_FORMAT)   # 39 bytes
VERDICT_HEADER_SIZE = struct.calcsize(VERDICT_HEADER_FORMAT)     # 40 bytes


class ProtocolError(Exception):
    """The bytes we received do not follow the protocol (cookie, type, length...)."""


# --------------------------------------------------------------------------- #
# Text helpers                                                                #
# --------------------------------------------------------------------------- #
def truncate_utf8(text: str, max_bytes: int) -> bytes:
    """Encode text as UTF-8 and cut it to max_bytes without splitting a character."""
    raw = text.encode(TEXT_ENCODING)
    if len(raw) <= max_bytes:
        return raw
    # errors="ignore" drops a multi-byte character (e.g. Hebrew) that the cut broke
    return raw[:max_bytes].decode(TEXT_ENCODING, errors="ignore").encode(TEXT_ENCODING)


def encode_name(name: str) -> bytes:
    """Name -> exactly 32 bytes: truncated if longer, padded with 0x00 if shorter."""
    return truncate_utf8(name, NAME_FIELD_SIZE).ljust(NAME_FIELD_SIZE, b"\x00")


def decode_name(field: bytes) -> str:
    """32-byte name field -> str. Everything from the first 0x00 is padding."""
    return field.split(b"\x00", 1)[0].decode(TEXT_ENCODING, errors="replace").strip()


def _check_header(cookie: int, msg_type: int, expected_type: int, packet: str) -> None:
    """Reject packets with a wrong magic cookie or message type."""
    if cookie != MAGIC_COOKIE:
        raise ProtocolError(f"{packet}: bad magic cookie 0x{cookie:08x}")
    if msg_type != expected_type:
        raise ProtocolError(f"{packet}: unexpected message type 0x{msg_type:x}")


def recv_exact(sock, num_bytes: int) -> bytes:
    """
    Read exactly num_bytes from a TCP socket.

    TCP is a byte stream, not a sequence of messages: one recv() may return part
    of a packet, or parts of two packets. So we call recv() until we have exactly
    what the field needs. An empty recv() means the peer closed the connection.
    """
    chunks = []
    remaining = num_bytes
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            received = num_bytes - remaining
            raise ConnectionError(f"peer closed the connection ({received}/{num_bytes} bytes)")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


# --------------------------------------------------------------------------- #
# Offer (UDP, Depot -> Terminal)                                              #
# --------------------------------------------------------------------------- #
def encode_offer(tcp_port: int, depot_name: str) -> bytes:
    return struct.pack(OFFER_FORMAT, MAGIC_COOKIE, MSG_TYPE_OFFER, tcp_port,
                       encode_name(depot_name))


def decode_offer(data: bytes):
    """Return (tcp_port, depot_name). Raise ProtocolError for anything invalid."""
    if len(data) < OFFER_SIZE:
        raise ProtocolError(f"offer: too short ({len(data)} bytes)")
    cookie, msg_type, tcp_port, raw_name = struct.unpack_from(OFFER_FORMAT, data)
    _check_header(cookie, msg_type, MSG_TYPE_OFFER, "offer")
    if tcp_port == 0:
        raise ProtocolError("offer: TCP port 0")
    return tcp_port, decode_name(raw_name)


# --------------------------------------------------------------------------- #
# Petition (TCP, Terminal -> Depot)                                           #
# --------------------------------------------------------------------------- #
def encode_petition(citizen_name: str, text: str) -> bytes:
    body = text.encode(TEXT_ENCODING)
    if not MIN_PETITION_BYTES <= len(body) <= MAX_PETITION_BYTES:
        raise ValueError(f"petition must be {MIN_PETITION_BYTES}-{MAX_PETITION_BYTES} "
                         f"bytes, got {len(body)}")
    header = struct.pack(PETITION_HEADER_FORMAT, MAGIC_COOKIE, MSG_TYPE_PETITION,
                         encode_name(citizen_name), len(body))
    return header + body


def read_petition(sock):
    """Read one petition from a TCP socket. Return (citizen_name, text)."""
    header = recv_exact(sock, PETITION_HEADER_SIZE)
    cookie, msg_type, raw_name, length = struct.unpack(PETITION_HEADER_FORMAT, header)
    _check_header(cookie, msg_type, MSG_TYPE_PETITION, "petition")
    if not MIN_PETITION_BYTES <= length <= MAX_PETITION_BYTES:
        raise ProtocolError(f"petition: invalid length {length}")
    text = recv_exact(sock, length).decode(TEXT_ENCODING, errors="replace")
    return decode_name(raw_name), text


# --------------------------------------------------------------------------- #
# Verdict (TCP, Depot -> Terminal)                                            #
# --------------------------------------------------------------------------- #
def encode_verdict(result: int, rival_name: str, rationale: str) -> bytes:
    if result not in RESULT_NAMES:
        raise ValueError(f"invalid result code 0x{result:x}")
    body = truncate_utf8(rationale, MAX_RATIONALE_BYTES)
    header = struct.pack(VERDICT_HEADER_FORMAT, MAGIC_COOKIE, MSG_TYPE_VERDICT, result,
                         encode_name(rival_name), len(body))
    return header + body


def read_verdict(sock):
    """Read one verdict from a TCP socket. Return (result, rival_name, rationale)."""
    header = recv_exact(sock, VERDICT_HEADER_SIZE)
    cookie, msg_type, result, raw_rival, length = struct.unpack(VERDICT_HEADER_FORMAT, header)
    _check_header(cookie, msg_type, MSG_TYPE_VERDICT, "verdict")
    if result not in RESULT_NAMES:
        raise ProtocolError(f"verdict: invalid result 0x{result:x}")
    rationale = recv_exact(sock, length).decode(TEXT_ENCODING, errors="replace")
    return result, decode_name(raw_rival), rationale
