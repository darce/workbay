"""Run the Canon lint CLI directly from its package."""

from .cli import canon_main

if __name__ == "__main__":
    raise SystemExit(canon_main(prog="workbay-canon-lint"))
