"""
Minimal streaming multipart/form-data parser for archive uploads.

Unlike Datasette's general purpose parser, uploaded parts are streamed
straight into caller-provided destination files inside the archive staging
directory, so a 256 MiB main database never creates a second copy in the
operating system temp directory. Text fields are buffered in memory.
"""

from __future__ import annotations


class MultipartError(ValueError):
    pass


def _parse_part_headers(block: bytes) -> dict[str, str]:
    headers: dict[str, str] = {}
    for raw_line in block.split(b"\r\n"):
        if not raw_line:
            continue
        try:
            line = raw_line.decode("utf-8")
        except UnicodeDecodeError:
            line = raw_line.decode("latin-1")
        if ":" not in line:
            continue
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    return headers


def _content_disposition(headers: dict[str, str]) -> tuple[str | None, str | None]:
    cd = headers.get("content-disposition", "")
    name = None
    filename = None
    for part in cd.split(";")[1:]:
        part = part.strip()
        if "=" not in part:
            continue
        key, _, value = part.partition("=")
        key = key.strip().lower()
        value = value.strip()
        if value.startswith('"') and value.endswith('"'):
            value = value[1:-1].replace('\\"', '"').replace("\\\\", "\\")
        if key == "name":
            name = value
        elif key == "filename":
            # Never trust path components supplied by the client.
            value = value.replace("\\", "/")
            if "/" in value:
                value = value.rsplit("/", 1)[-1]
            filename = value
    return name, filename


class _Part:
    __slots__ = ("filename", "headers", "name", "path")

    def __init__(self, name, filename, headers, path=None):
        self.name = name
        self.filename = filename
        self.headers = headers
        # path is set for file parts streamed to disk
        self.path = path


def scan_delimiter(buffer: bytearray, delimiter: bytes) -> tuple[int, bool]:
    """
    Scan ``buffer`` for a multipart boundary.

    Returns ``(index, confirmed)``:

    * ``confirmed`` is True when a real boundary (followed by "--" or a line
      ending) was found at ``index``. Near-misses such as "\\r\\n--BOUNDX"
      are skipped, so payload text is never mistaken for a separator.
    * ``confirmed`` is False when the only candidate sits at the buffer tail
      with its two deciding suffix bytes not fully received; the caller must
      retain from ``index`` and wait for more chunks.
    * ``(-1, False)`` means no delimiter text is present.
    """
    search_from = 0
    pending = -1
    while True:
        idx = buffer.find(delimiter, search_from)
        if idx == -1:
            return pending, False
        after = idx + len(delimiter)
        available = len(buffer) - after
        if available < 2:
            # Suffix not fully received yet; remember the earliest candidate.
            if pending == -1:
                pending = idx
            search_from = idx + 1
            continue
        tail = bytes(buffer[after : after + 2])
        if tail in (b"--", b"\r\n", b"\n"):
            return idx, True
        # Near-miss (e.g. boundary text followed by other characters).
        search_from = idx + 1


def scan_boundary(buffer: bytearray, boundary: bytes) -> tuple[int, bool]:
    """Preamble variant scanning for a bare boundary (no CRLF prefix)."""
    return scan_delimiter(buffer, boundary)


async def parse_multipart(
    receive,
    content_type: str,
    destinations: dict[str, str],
    *,
    max_fields: int = 100,
    max_field_bytes: int = 64 * 1024,
):
    """
    Parse a multipart/form-data request from an ASGI ``receive`` callable.

    ``destinations`` maps form field names to output file paths. Parts for
    those fields are streamed directly to disk. Any other file parts are
    rejected. Text fields are returned in the result dict.

    Returns ``(fields, files)`` where ``files`` maps field name to the path
    from ``destinations``. Raises MultipartError on any protocol problem.
    """
    media, _, params = content_type.partition(";")
    if media.strip().lower() != "multipart/form-data":
        raise MultipartError("Expected Content-Type multipart/form-data")
    boundary = None
    for param in params.split(";"):
        key, sep, value = param.partition("=")
        if sep and key.strip().lower() == "boundary":
            boundary = value.strip().strip('"')
            break
    if not boundary:
        raise MultipartError("Missing multipart boundary")

    boundary_bytes = b"--" + boundary.encode("latin-1")
    delimiter = b"\r\n" + boundary_bytes
    buffer = bytearray()
    fields: dict[str, str] = {}
    files: dict[str, str] = {}
    state = "preamble"
    current = None  # active _Part
    out_fp = None
    field_buf = bytearray()
    field_count = 0
    finished = False

    def close_file():
        nonlocal out_fp
        if out_fp is not None:
            out_fp.close()
            out_fp = None

    try:
        while not finished:
            message = await receive()
            mtype = message.get("type")
            if mtype == "http.disconnect":
                raise MultipartError("Client disconnected during upload")
            if mtype is not None and mtype != "http.request":
                continue
            chunk = message.get("body", b"")
            if chunk:
                buffer.extend(chunk)
            more = message.get("more_body", False)

            while True:
                if state == "preamble":
                    idx, confirmed = scan_boundary(buffer, boundary_bytes)
                    if not confirmed:
                        if idx != -1:
                            # Boundary text at the tail; wait for its suffix.
                            del buffer[:idx]
                        else:
                            # Keep only a possible partial boundary.
                            del buffer[
                                : max(0, len(buffer) - len(boundary_bytes) + 1)
                            ]
                        break
                    del buffer[: idx + len(boundary_bytes)]
                    if bytes(buffer[:2]) == b"--":
                        # Empty form: immediate closing boundary.
                        finished = True
                        break
                    if bytes(buffer[:2]) == b"\r\n":
                        del buffer[:2]
                    elif bytes(buffer[:1]) == b"\n":
                        del buffer[:1]
                    state = "headers"

                elif state == "headers":
                    marker = buffer.find(b"\r\n\r\n")
                    if marker == -1:
                        if len(buffer) > 64 * 1024:
                            raise MultipartError("Part headers too large")
                        break
                    header_block = bytes(buffer[:marker])
                    del buffer[: marker + 4]
                    part_headers = _parse_part_headers(header_block)
                    name, filename = _content_disposition(part_headers)
                    if not name:
                        raise MultipartError("Part is missing a form field name")
                    if filename is not None:
                        if name not in destinations:
                            raise MultipartError(
                                f"Unexpected file field {name!r}; expected one of "
                                f"{sorted(destinations)}"
                            )
                        path = destinations[name]
                        current = _Part(name, filename, part_headers, path=path)
                        # Synchronous streaming write is intentional: this
                        # parser applies back-pressure as ASGI chunks arrive.
                        out_fp = open(path, "wb")  # noqa: ASYNC230, SIM115
                        files[name] = path
                    else:
                        field_count += 1
                        if field_count > max_fields:
                            raise MultipartError("Too many form fields")
                        current = _Part(name, filename, part_headers)
                        field_buf = bytearray()
                    state = "body"

                elif state == "body":
                    # A real boundary must be followed by "--" or a line
                    # ending; near-miss text (e.g. "\r\n--BOUNDX") stays part
                    # of the body. A tail candidate with an incomplete suffix
                    # is retained until more chunks arrive.
                    idx, confirmed = scan_delimiter(buffer, delimiter)
                    if not confirmed:
                        retain_from = (
                            idx
                            if idx != -1
                            else max(0, len(buffer) - (len(delimiter) - 1))
                        )
                        payload = bytes(buffer[:retain_from])
                        if payload:
                            del buffer[:retain_from]
                            if out_fp is not None:
                                out_fp.write(payload)
                            else:
                                if len(field_buf) + len(payload) > max_field_bytes:
                                    raise MultipartError("Form field too large")
                                field_buf.extend(payload)
                        break
                    payload = bytes(buffer[:idx])
                    del buffer[: idx + len(delimiter)]
                    if out_fp is not None:
                        out_fp.write(payload)
                        close_file()
                    else:
                        field_buf.extend(payload)
                        fields[current.name] = bytes(field_buf).decode("utf-8")
                    current = None
                    field_buf = bytearray()
                    if bytes(buffer[:2]) == b"--":
                        finished = True
                        break
                    if bytes(buffer[:2]) == b"\r\n":
                        del buffer[:2]
                    elif bytes(buffer[:1]) == b"\n":
                        del buffer[:1]
                    state = "headers"

            if not more:
                if not finished:
                    raise MultipartError("Truncated multipart body")
                break
    finally:
        close_file()

    return fields, files
