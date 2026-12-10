"""Deterministic payload envelopes used to detect cross-buffer data mixing."""

from __future__ import annotations

import struct
from dataclasses import dataclass

MAGIC = b"IORB"
HEADER_FORMAT = ">4sQQI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


@dataclass(frozen=True)
class PayloadHeader:
    magic: bytes
    request_id: int
    seed: int
    declared_length: int
    token_tag: bytes


def build_payload(
    request_id: int,
    request_token: str,
    length: int,
    seed: int = 0,
) -> bytes:
    if length < HEADER_SIZE + 8:
        raise ValueError("payload length is too small for the identity envelope")
    token_tag = request_token.encode("utf-8")[:64]
    header = struct.pack(
        HEADER_FORMAT,
        MAGIC,
        request_id,
        seed & 0xFFFFFFFFFFFFFFFF,
        length,
    )
    pattern = header + token_tag + b"|io-uring-buffer-ring-guard|"
    payload = bytearray(length)
    for index in range(length):
        payload[index] = pattern[index % len(pattern)]
    return bytes(payload)


def parse_payload(data: bytes | bytearray | None) -> PayloadHeader:
    if data is None or len(data) < HEADER_SIZE:
        raise ValueError("payload is too short")
    magic, request_id, seed, declared_length = struct.unpack_from(
        HEADER_FORMAT, bytes(data), 0
    )
    if magic != MAGIC:
        raise ValueError("payload magic mismatch")
    token_end = data.find(b"|", HEADER_SIZE)
    token_tag = bytes(data[HEADER_SIZE:token_end]) if token_end > HEADER_SIZE else b""
    return PayloadHeader(
        magic=magic,
        request_id=request_id,
        seed=seed,
        declared_length=declared_length,
        token_tag=token_tag,
    )
