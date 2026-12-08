"""
Native SQLite WAL (Write-Ahead Log) format handling.

Implements just enough of the binary format described in
https://www.sqlite.org/walformat.html to:

* validate a WAL file against its checkpoint main database, and
* reconstruct any complete commit point as a self-contained SQLite database
  file that opens without a WAL sidecar.

Everything here is synchronous and uses the standard library only.
"""

from __future__ import annotations

import struct

# ---------------------------------------------------------------------------
# Format constants
# ---------------------------------------------------------------------------

WAL_HEADER_SIZE = 32
WAL_FRAME_HEADER_SIZE = 24

# The on-disk magic number's least significant bit records the byte order
# used when computing checksums: a set bit means big-endian words, a clear
# bit means little-endian words (see sqliteInt.h WAL_MAGIC).
WAL_MAGIC_LE = 0x377F0682
WAL_MAGIC_BE = 0x377F0683
WAL_MAGICS = (WAL_MAGIC_LE, WAL_MAGIC_BE)

# SQLite database header
DB_HEADER_SIZE = 100
DB_MAGIC = b"SQLite format 3\x00"
DB_PAGE_SIZE_OFFSET = 16
# A stored page size of 1 encodes the 65536 byte page size.
DB_LARGE_PAGE_SIZE = 65536
VALID_PAGE_SIZES = {512, 1024, 2048, 4096, 8192, 16384, 32768, 65536}


class WalError(ValueError):
    """Raised when a WAL/main-database pair is not a valid archive."""


# ---------------------------------------------------------------------------
# Checksum (the WAL's two 32-bit running checksums)
# ---------------------------------------------------------------------------


def _checksum_step(s0: int, s1: int, data: bytes, big_endian: bool) -> tuple[int, int]:
    """Accumulate one checksum step over ``data`` (must be a multiple of 8)."""
    if len(data) % 8:
        raise WalError("Checksum input is not a multiple of 8 bytes")
    prefix = ">" if big_endian else "<"
    mask = 0xFFFFFFFF
    words = struct.unpack(f"{prefix}{len(data) // 4}I", data)
    for i in range(0, len(words), 2):
        s0 = (s0 + words[i] + s1) & mask
        s1 = (s1 + words[i + 1] + s0) & mask
    return s0, s1


# ---------------------------------------------------------------------------
# Main database header helpers
# ---------------------------------------------------------------------------


def read_main_page_size(main_path) -> int:
    """Read and validate the page size recorded in a main database header."""
    with open(main_path, "rb") as fp:
        header = fp.read(DB_HEADER_SIZE)
    if len(header) < DB_HEADER_SIZE:
        raise WalError("Main database file is shorter than the SQLite header")
    if header[:16] != DB_MAGIC:
        raise WalError("Main database is not a SQLite file (bad header magic)")
    raw = struct.unpack(">H", header[DB_PAGE_SIZE_OFFSET : DB_PAGE_SIZE_OFFSET + 2])[0]
    page_size = DB_LARGE_PAGE_SIZE if raw == 1 else raw
    if page_size not in VALID_PAGE_SIZES:
        raise WalError(f"Main database has unsupported page size: {page_size}")
    return page_size


# ---------------------------------------------------------------------------
# WAL scanning result
# ---------------------------------------------------------------------------


class CommitPoint:
    """A single complete transaction found in the WAL."""

    __slots__ = ("commit_index", "db_size_pages", "end_offset", "frame_count")

    def __init__(self, commit_index, frame_count, db_size_pages, end_offset):
        # 1-based position among committed transactions.
        self.commit_index = commit_index
        # Number of WAL frames through and including this commit.
        self.frame_count = frame_count
        # Database size (in pages) recorded on the commit frame.
        self.db_size_pages = db_size_pages
        # Byte offset just past the commit frame in the WAL file.
        self.end_offset = end_offset


class WalScan:
    """Validated contents of a WAL file."""

    __slots__ = (
        "big_endian_checksum",
        "checksum0",
        "checksum1",
        "commits",
        "file_size",
        "frame_size",
        "page_size",
        "salt1",
        "salt2",
        "total_frames",
    )

    def __init__(
        self,
        *,
        page_size,
        big_endian_checksum,
        salt1,
        salt2,
        checksum0,
        checksum1,
        frame_size,
        commits,
        total_frames,
        file_size,
    ):
        self.page_size = page_size
        self.big_endian_checksum = big_endian_checksum
        self.salt1 = salt1
        self.salt2 = salt2
        # Running checksum after the last complete frame.
        self.checksum0 = checksum0
        self.checksum1 = checksum1
        self.frame_size = frame_size
        self.commits = commits
        self.total_frames = total_frames
        self.file_size = file_size


def scan_wal(wal_path, main_page_size: int) -> WalScan:
    """
    Validate a WAL file and return its complete commit points.

    A truncated final frame (dangling partial bytes) is ignored, as are
    complete frames that never ended in a commit. Every complete frame is
    fully validated: salt generation markers and checksums must match, even
    when the damage sits after the last valid commit.
    """
    with open(wal_path, "rb") as fp:
        data = fp.read()
    file_size = len(data)

    if file_size < WAL_HEADER_SIZE:
        raise WalError("Truncated WAL file header")

    magic, format_version, page_size, _ckpt_seq, salt1, salt2, c0, c1 = (
        struct.unpack(">IIIIIIII", data[:WAL_HEADER_SIZE])
    )

    if magic not in WAL_MAGICS:
        raise WalError("Bad WAL magic number")
    big_endian = magic == WAL_MAGIC_BE
    if format_version != 3007000:
        raise WalError(f"Unsupported WAL format version: {format_version}")

    if page_size != main_page_size:
        raise WalError(
            f"WAL page size {page_size} does not match main database "
            f"page size {main_page_size}"
        )
    if page_size not in VALID_PAGE_SIZES:
        raise WalError(f"WAL declares unsupported page size: {page_size}")

    # The header checksum covers the first 24 bytes of the WAL header.
    exp0, exp1 = _checksum_step(0, 0, data[:24], big_endian)
    if (exp0, exp1) != (c0, c1):
        raise WalError("WAL header checksum mismatch")

    frame_size = WAL_FRAME_HEADER_SIZE + page_size
    body_len = file_size - WAL_HEADER_SIZE
    complete_frames = body_len // frame_size

    commits: list[CommitPoint] = []
    running0, running1 = c0, c1

    for frame_index in range(complete_frames):
        start = WAL_HEADER_SIZE + frame_index * frame_size
        fh = data[start : start + WAL_FRAME_HEADER_SIZE]
        pgno, db_size_after, f_salt1, f_salt2, fc0, fc1 = struct.unpack(
            ">IIIIII", fh
        )
        page = data[
            start + WAL_FRAME_HEADER_SIZE : start + WAL_FRAME_HEADER_SIZE + page_size
        ]

        # Generation markers: every frame must carry the WAL header's salts.
        if f_salt1 != salt1 or f_salt2 != salt2:
            raise WalError(
                f"WAL frame {frame_index + 1} salt generation marker mismatch"
            )
        if pgno < 1:
            raise WalError(f"WAL frame {frame_index + 1} has invalid page number")

        # Checksum covers the first 8 bytes of the frame header (page number
        # and commit size) followed by the page content; the salt and stored
        # checksum fields themselves are not part of the running sum. It is
        # seeded with the running checksum of everything before the frame.
        running0, running1 = _checksum_step(running0, running1, fh[:8], big_endian)
        running0, running1 = _checksum_step(running0, running1, page, big_endian)
        if (running0, running1) != (fc0, fc1):
            raise WalError(f"WAL frame {frame_index + 1} checksum mismatch")

        if db_size_after > 0:
            if db_size_after < pgno:
                raise WalError(
                    f"WAL frame {frame_index + 1} commit size "
                    f"{db_size_after} is smaller than its page number {pgno}"
                )
            commits.append(
                CommitPoint(
                    commit_index=len(commits) + 1,
                    frame_count=frame_index + 1,
                    db_size_pages=db_size_after,
                    end_offset=start + frame_size,
                )
            )

    return WalScan(
        page_size=page_size,
        big_endian_checksum=big_endian,
        salt1=salt1,
        salt2=salt2,
        checksum0=running0,
        checksum1=running1,
        frame_size=frame_size,
        commits=commits,
        total_frames=complete_frames,
        file_size=file_size,
    )


# ---------------------------------------------------------------------------
# Snapshot reconstruction
# ---------------------------------------------------------------------------


def build_snapshot(main_path, wal_path, scan: WalScan, commit: CommitPoint, out_path):
    """
    Materialise the database state at ``commit`` into ``out_path``.

    The main database supplies the checkpoint pages; WAL frames through the
    chosen commit overwrite pages by page number. The resulting file is a
    plain database (no WAL sidecar needed) truncated/grown to the size the
    committing transaction recorded.
    """
    target_pages = commit.db_size_pages
    target_size = target_pages * scan.page_size

    # Page number -> bytes, lazily filled from the main database for pages
    # the WAL never overwrote. The common case (small transactions against a
    # large history database) keeps almost everything on disk.
    wal_pages: dict[int, bytes] = {}
    with open(wal_path, "rb") as wal_fp:
        for frame_index in range(commit.frame_count):
            start = WAL_HEADER_SIZE + frame_index * scan.frame_size
            wal_fp.seek(start)
            fh = wal_fp.read(WAL_FRAME_HEADER_SIZE)
            pgno = struct.unpack(">I", fh[:4])[0]
            page = wal_fp.read(scan.page_size)
            if len(page) != scan.page_size:  # pragma: no cover - scan validated
                raise WalError("Short WAL page while building snapshot")
            wal_pages[pgno] = page

    written = 0
    with open(main_path, "rb") as main_fp, open(out_path, "wb") as out_fp:
        # Page 1 is always present; keep the checkpoint header's change
        # counter and file-change-counter semantics by only swapping in the
        # WAL version of page 1 when the transaction wrote it.
        for pgno in range(1, target_pages + 1):
            page = wal_pages.get(pgno)
            if page is None:
                main_fp.seek((pgno - 1) * scan.page_size)
                page = main_fp.read(scan.page_size)
                if len(page) != scan.page_size:
                    raise WalError(
                        f"Main database is missing page {pgno} needed by snapshot"
                    )
            out_fp.write(page)
            written += scan.page_size

    if written != target_size:  # pragma: no cover - arithmetic invariant
        raise WalError("Snapshot build produced an unexpected file size")

    _verify_snapshot(out_path, scan.page_size, target_pages)


def _verify_snapshot(path, page_size: int, expected_pages: int) -> None:
    """Cheap structural sanity check on a freshly built snapshot."""
    with open(path, "rb") as fp:
        header = fp.read(DB_HEADER_SIZE)
        if len(header) < DB_HEADER_SIZE or header[:16] != DB_MAGIC:
            raise WalError("Rebuilt snapshot has an invalid database header")
        fp.seek(0, 2)
        size = fp.tell()
    if size != expected_pages * page_size:
        raise WalError("Rebuilt snapshot has an unexpected size")
