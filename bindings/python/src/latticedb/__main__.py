"""Allow running the LatticeDB CLI via ``python -m latticedb <command>``."""

from __future__ import annotations

from latticedb._cli import main

if __name__ == "__main__":
    raise SystemExit(main())
