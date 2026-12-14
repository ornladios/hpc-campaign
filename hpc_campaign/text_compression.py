"""Compression formats for text replicas (independent of embedded blob wrapping)."""

import bz2
import gzip
import lzma
from pathlib import Path
from typing import Any

import lz4.frame  # type: ignore[import-untyped]
import zstandard


def inspect_text_storage(filename: str) -> tuple[str, int]:
    """Validate a compressed stream and count decoded bytes without retaining them."""
    suffix = Path(filename).suffix.lower()
    codec = {".zst": "zstd", ".zstd": "zstd", ".gz": "gzip", ".xz": "xz", ".bz2": "bzip2", ".lz4": "lz4"}.get(suffix)
    if codec is None:
        return "none", Path(filename).stat().st_size
    decoded: Any
    with open(filename, "rb") as source:
        if codec == "zstd":
            decoder = zstandard.ZstdDecompressor().decompressobj()
            length = 0
            while block := source.read(4096):
                while block:
                    if decoder.eof:
                        decoder = zstandard.ZstdDecompressor().decompressobj()
                    length += len(decoder.decompress(block))
                    block = decoder.unused_data
            if not decoder.eof:
                raise EOFError("Incomplete zstd text stream")
            return codec, length
        if codec == "gzip":
            decoded = gzip.GzipFile(fileobj=source)
        elif codec == "xz":
            decoded = lzma.LZMAFile(source)
        elif codec == "bzip2":
            decoded = bz2.BZ2File(source)
        else:
            decoded = lz4.frame.open(source, "rb")
        length = 0
        with decoded:
            while block := decoded.read(1024 * 1024):
                length += len(block)
    return codec, length
