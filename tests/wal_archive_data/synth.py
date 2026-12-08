"""
Helpers to synthesise WAL files exercising the non-default checksum byte
order and damage located after the final legal commit.

Real databases on this platform write little-endian-checksum WALs, so the
big-endian code path and a corrupt frame positioned strictly after the last
commit are constructed frame-by-frame here.
"""

from __future__ import annotations

import struct
from pathlib import Path

from wal_archive.wal import (
    WAL_FRAME_HEADER_SIZE,
    WAL_HEADER_SIZE,
    WAL_MAGIC_BE,
    _checksum_step,
)


def flip_to_big_endian_checksums(wal_path: Path, dest: Path) -> Path:
    """
    Rewrite a valid WAL so its magic declares big-endian checksums and
    recompute every checksum accordingly. Salts, page numbers and page
    contents are preserved.
    """
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    frame_size = WAL_FRAME_HEADER_SIZE + page_size
    frames = (len(data) - WAL_HEADER_SIZE) // frame_size

    # Header: swap magic then recompute the header checksum over bytes 0..23.
    struct.pack_into(">I", data, 0, WAL_MAGIC_BE)
    h0, h1 = _checksum_step(0, 0, bytes(data[:24]), big_endian=True)
    struct.pack_into(">II", data, 24, h0, h1)

    running0, running1 = h0, h1
    for i in range(frames):
        base = WAL_HEADER_SIZE + i * frame_size
        frame_header = data[base : base + WAL_FRAME_HEADER_SIZE]
        pgno, dbsize = struct.unpack(">II", frame_header[:8])
        page = bytes(
            data[base + WAL_FRAME_HEADER_SIZE : base + WAL_FRAME_HEADER_SIZE + page_size]
        )
        running0, running1 = _checksum_step(
            running0, running1,
            struct.pack(">II", pgno, dbsize),
            big_endian=True,
        )
        running0, running1 = _checksum_step(
            running0, running1, page, big_endian=True
        )
        struct.pack_into(">II", data, base + 16, running0, running1)

    dest.write_bytes(data)
    return dest


def corrupt_checksum_after_last_commit(wal_path: Path, dest: Path) -> Path:
    """
    Append a complete frame carrying a valid salt but a wrong checksum,
    placed after every legal commit. It must be rejected even though all
    committed frames remain intact.
    """
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    frame_size = WAL_FRAME_HEADER_SIZE + page_size
    frames = (len(data) - WAL_HEADER_SIZE) // frame_size
    salt1 = struct.unpack(">I", data[16:20])[0]
    salt2 = struct.unpack(">I", data[20:24])[0]

    # Duplicate a committed page's bytes so the frame looks complete, but
    # deliberately store zero checksums that cannot match the running sum.
    sample_page = bytes(
        data[
            WAL_HEADER_SIZE
            + WAL_FRAME_HEADER_SIZE : WAL_HEADER_SIZE
            + WAL_FRAME_HEADER_SIZE
            + page_size
        ]
    )
    fake_header = struct.pack(
        ">IIIIII",
        1,  # page number
        0,  # not a commit marker
        salt1,
        salt2,
        0,
        0,
    )
    data.extend(fake_header)
    data.extend(sample_page)
    dest.write_bytes(data)
    # Sanity: the new frame is genuinely beyond all original frames.
    assert frames >= 1
    return dest
