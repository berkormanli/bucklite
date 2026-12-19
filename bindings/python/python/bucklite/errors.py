"""Structured error taxonomy matching docs/api-reference.md."""

from __future__ import annotations


class BuckliteError(Exception):
    """Exception raised by Bucklite operations with a structured error code."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"[{code}] {message}")
