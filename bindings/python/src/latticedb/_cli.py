"""Zero-install CLI entrypoint (`latticedb`, `uvx latticedb`, `python -m latticedb`)."""

from __future__ import annotations

from collections.abc import Sequence
from ctypes import c_char_p
import sys
from typing import Optional

from latticedb._bindings import LatticeUnsupportedError, get_lib


def run_cli(argv: Optional[Sequence[str]] = None) -> int:
    """Invoke the embedded native LatticeDB CLI with ``argv`` (excluding program name).

    Args:
        argv: CLI arguments after the program name (defaults to ``sys.argv[1:]``).

    Returns:
        Integer process exit status (``0`` on success, non-zero on error).
    """
    lib = get_lib()
    if not lib._has_cli_run:
        raise LatticeUnsupportedError(
            "lattice_cli_run is not available in the loaded liblattice library"
        )

    args = list(sys.argv[1:] if argv is None else argv)
    full_argv = ["latticedb", *args]
    encoded = [arg.encode("utf-8") for arg in full_argv]
    c_argv = (c_char_p * len(encoded))(*encoded)
    return int(lib._lib.lattice_cli_run(len(encoded), c_argv))


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Console-script entrypoint for ``latticedb``."""
    return run_cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
