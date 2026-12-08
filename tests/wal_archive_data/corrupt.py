"""Corruption / truncation builders for wal_archive negative tests."""

from __future__ import annotations

import shutil
import struct
from pathlib import Path

WAL_HEADER_SIZE = 32
WAL_FRAME_HEADER_SIZE = 24


def truncate_mid_last_frame(wal_path: Path, dest: Path) -> Path:
    """
    Cut the last frame so only part of its bytes remain.

    A duplicate of an existing complete frame is appended first, so all of
    the original commits stay complete and only the dangling tail is lost.
    """
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    frame_size = WAL_FRAME_HEADER_SIZE + page_size
    body = len(data) - WAL_HEADER_SIZE
    frames = body // frame_size
    assert frames >= 1
    # Duplicate the final complete frame, then truncate the copy mid-page.
    last_frame = bytes(
        data[WAL_HEADER_SIZE + (frames - 1) * frame_size : WAL_HEADER_SIZE + frames * frame_size]
    )
    data.extend(last_frame)
    total = len(data)
    cut_at = total - page_size // 2
    dest.write_bytes(bytes(data[:cut_at]))
    # The cut must land inside the duplicated trailing frame.
    assert total - frame_size < cut_at < total
    return dest


def truncate_header(wal_path: Path, dest: Path, keep: int = 16) -> Path:
    dest.write_bytes(Path(wal_path).read_bytes()[:keep])
    return dest


def corrupt_magic(wal_path: Path, dest: Path) -> Path:
    data = bytearray(Path(wal_path).read_bytes())
    struct.pack_into(">I", data, 0, 0xDEADBEEF)
    dest.write_bytes(data)
    return dest


def corrupt_page_size(wal_path: Path, dest: Path) -> Path:
    data = bytearray(Path(wal_path).read_bytes())
    current = struct.unpack(">I", data[8:12])[0]
    # Pick a different valid-looking page size; the main DB still records its
    # own, so this must be rejected as a page-size mismatch either way.
    other = 1024 if current != 1024 else 2048
    struct.pack_into(">I", data, 8, other)
    dest.write_bytes(data)
    return dest


def corrupt_frame_salt(wal_path: Path, dest: Path, frame_index: int = 0) -> Path:
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    offset = WAL_HEADER_SIZE + frame_index * (WAL_FRAME_HEADER_SIZE + page_size)
    salt1 = struct.unpack(">I", data[offset + 8 : offset + 12])[0]
    struct.pack_into(">I", data, offset + 8, salt1 ^ 0xFFFFFFFF)
    dest.write_bytes(data)
    return dest


def corrupt_frame_checksum(wal_path: Path, dest: Path, frame_index: int = 0) -> Path:
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    offset = WAL_HEADER_SIZE + frame_index * (WAL_FRAME_HEADER_SIZE + page_size)
    cksum = struct.unpack(">I", data[offset + 16 : offset + 20])[0]
    struct.pack_into(">I", data, offset + 16, cksum ^ 0x00000001)
    dest.write_bytes(data)
    return dest


def corrupt_page_content(wal_path: Path, dest: Path, frame_index: int = 0) -> Path:
    """Flip a page byte; the frame checksum then no longer matches."""
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    frame_size = WAL_FRAME_HEADER_SIZE + page_size
    offset = WAL_HEADER_SIZE + frame_index * frame_size + WAL_FRAME_HEADER_SIZE
    # Flip a byte well inside the page.
    data[offset + page_size // 2] ^= 0xFF
    dest.write_bytes(data)
    return dest


def append_garbage_frame(wal_path: Path, dest: Path) -> Path:
    """Append a complete-looking but salt-mismatched frame after the WAL."""
    data = bytearray(Path(wal_path).read_bytes())
    page_size = struct.unpack(">I", data[8:12])[0]
    bad_header = struct.pack(
        ">IIIIII",
        1,  # page number
        0,  # not a commit
        0x0BADCAFE,  # wrong salt1
        0x0BADCAFE,  # wrong salt2
        0,
        0,
    )
    data.extend(bad_header)
    data.extend(b"\x00" * page_size)
    dest.write_bytes(data)
    return dest


def copy_file(src: Path, dest: Path) -> Path:
    shutil.copyfile(src, dest)
    return dest
