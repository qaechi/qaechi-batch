"""Command line. The commands arrive with the coordinator (see the README):

  qaechi-batch serve                      the coordinator (extra `server`)
  qaechi-batch validate <manifest>        check a manifest without publishing
  qaechi-batch submit <manifest> [--wait] start a run
  qaechi-batch status|wait|cancel|retry-failed <runId>
  qaechi-batch report <runId>
"""

from __future__ import annotations

import argparse
import sys

from . import __version__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qaechi-batch",
                                     description="Run qaechi extraction over many documents.")
    parser.add_argument("--version", action="version", version=f"qaechi-batch {__version__}")
    parser.parse_args(argv)
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
