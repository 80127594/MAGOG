#!/usr/bin/env python3

from __future__ import annotations
from pathlib import Path

import argparse
import sys
import catalog
import library

def main(argv: list[str] | None = None) -> int:
    modules = {
        "catalog": catalog.main,
        "library": library.main
    }
    verbs = {
        "catalog": ("update", "search", "show"),
        "library": ("scan", "link", "show", "remove")
    }
    parser = argparse.ArgumentParser(
        prog="magog",
        description="MA-GOG: My Archive (GOG)"
    )
    parser.add_argument(
        "module",
        metavar="{" + ",".join(modules) + "}",
        help="module to run"
    )
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)

    matches = [name for name in modules if name.startswith(args.module)]

    if len(matches) != 1:
        parser.error(
            f"ambiguous module {args.module!r}: "
            + ("ambiguous: " + ", ".join(matches) if matches else "not recognized")
        )

    module = matches[0]
    module_arguments = args.arguments
    if module_arguments and not module_arguments[0].startswith("-"):
        verb = module_arguments[0]
        verb_matches = [name for name in verbs[module] if name.startswith(verb)]

        if len(verb_matches) == 1:
            module_arguments[0] = verb_matches[0]
        elif len(verb_matches) > 1:
            parser.error(f"verb {verb!r} is ambiguous: "+ ", ".join(verb_matches))

    module_prog = (f"{Path(sys.argv[0]).name} {module}")
    return modules[module](module_arguments, prog=module_prog)

if __name__ == "__main__":
    raise SystemExit(main())