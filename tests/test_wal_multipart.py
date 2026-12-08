"""Unit tests for the streaming multipart parser."""

from __future__ import annotations

import pytest

from wal_archive.multipart_stream import MultipartError, parse_multipart


def make_request(parts: list[bytes]):
    """Build an ASGI receive callable that yields the given chunks."""
    chunks = list(parts)

    async def receive():
        if chunks:
            body = chunks.pop(0)
            return {"type": "http.request", "body": body, "more_body": bool(chunks)}
        return {"type": "http.request", "body": b"", "more_body": False}

    return receive


def build_multipart(boundary: str, fields: list[tuple[str, str, bytes | None]]):
    """
    fields: list of (name, filename-or-None, content).
    Returns (content_type, full_body).
    """
    lines = []
    for name, filename, content in fields:
        lines.append(f"--{boundary}\r\n".encode())
        if filename is None:
            lines.append(
                f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
            )
        else:
            lines.append(
                (
                    f'Content-Disposition: form-data; name="{name}"; '
                    f'filename="{filename}"\r\n'
                    "Content-Type: application/octet-stream\r\n\r\n"
                ).encode()
            )
        lines.append(content)
        lines.append(b"\r\n")
    lines.append(f"--{boundary}--\r\n".encode())
    return (
        f"multipart/form-data; boundary={boundary}",
        b"".join(lines),
    )


@pytest.mark.asyncio
async def test_parses_files_and_fields(tmp_path):
    main = tmp_path / "main.db"
    wal = tmp_path / "wal.bin"
    ct, body = build_multipart(
        "BOUND",
        [
            ("main", "main.db", b"DB-BYTES" * 100),
            ("archive_id", None, b"arc-1"),
            ("wal", "w.bin", b"WAL-BYTES" * 50),
        ],
    )
    # Split across several ASGI chunks, including tiny ones.
    chunks = [body[i : i + 7] for i in range(0, len(body), 7)]
    fields, files = await parse_multipart(
        make_request(chunks),
        ct,
        {"main": str(main), "wal": str(wal)},
    )
    assert fields["archive_id"] == "arc-1"
    assert main.read_bytes() == b"DB-BYTES" * 100
    assert wal.read_bytes() == b"WAL-BYTES" * 50
    assert set(files) == {"main", "wal"}


@pytest.mark.asyncio
async def test_rejects_unexpected_file_field(tmp_path):
    main = tmp_path / "main.db"
    ct, body = build_multipart(
        "B", [("evil", "x.db", b"data")]
    )
    with pytest.raises(MultipartError, match="Unexpected file field"):
        await parse_multipart(
            make_request([body]), ct, {"main": str(main)}
        )
    # Nothing was written for the rejected field.
    assert not main.exists()


@pytest.mark.asyncio
async def test_rejects_truncated_body(tmp_path):
    main = tmp_path / "main.db"
    wal = tmp_path / "wal.bin"
    ct, body = build_multipart(
        "B", [("main", "m.db", b"x"), ("wal", "w.bin", b"y")]
    )
    truncated = body[: len(body) // 2]
    with pytest.raises(MultipartError, match="Truncated"):
        await parse_multipart(
            make_request([truncated]),
            ct,
            {"main": str(main), "wal": str(wal)},
        )


@pytest.mark.asyncio
async def test_rejects_wrong_content_type(tmp_path):
    with pytest.raises(MultipartError, match="multipart/form-data"):
        await parse_multipart(
            make_request([b"{}"]),
            "application/json",
            {"main": str(tmp_path / "m")},
        )


@pytest.mark.asyncio
async def test_rejects_missing_boundary(tmp_path):
    with pytest.raises(MultipartError, match="boundary"):
        await parse_multipart(
            make_request([b""]),
            "multipart/form-data",
            {"main": str(tmp_path / "m")},
        )


@pytest.mark.asyncio
async def test_handles_binary_content_that_contains_boundary_like_bytes(
    tmp_path,
):
    # Payload bytes that contain the boundary text without the required CRLF
    # prefix, plus a CRLF followed by a near-miss boundary, must be treated
    # as content rather than part delimiters.
    main = tmp_path / "main.db"
    payload = (
        b"prefix--BOUND-inline"
        + b"\x00\xff" * 50
        + b"\r\n--BOUNDX-not-the-real-one"
        + b"suffix"
    )
    ct, body = build_multipart(
        "BOUND", [("main", "m.db", payload)]
    )
    _fields, files = await parse_multipart(
        make_request([body]), ct, {"main": str(main)}
    )
    assert main.read_bytes() == payload
    assert "main" in files


@pytest.mark.asyncio
@pytest.mark.parametrize("chunk_size", [1, 2, 3, 5, 7, 13, 64, 4096])
async def test_parser_survives_arbitrary_chunk_splits(tmp_path, chunk_size):
    main = tmp_path / "main.db"
    wal = tmp_path / "wal.bin"
    main_payload = bytes(range(256)) * 40 + b"\r\n--CHUNKX-near-miss"
    wal_payload = b"wal" * 300
    ct, body = build_multipart(
        "CHUNK",
        [
            ("main", "m.db", main_payload),
            ("label", None, b"hello"),
            ("wal", "w.bin", wal_payload),
        ],
    )
    chunks = [body[i : i + chunk_size] for i in range(0, len(body), chunk_size)]
    fields, files = await parse_multipart(
        make_request(chunks),
        ct,
        {"main": str(main), "wal": str(wal)},
    )
    assert fields["label"] == "hello"
    assert main.read_bytes() == main_payload
    assert wal.read_bytes() == wal_payload
    assert set(files) == {"main", "wal"}
