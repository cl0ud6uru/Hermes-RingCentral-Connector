"""Use the same Python and dependencies as the installed Hermes CLI."""
import argparse
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("suite", choices=("unit", "gateway"))
    parser.add_argument("--hermes-root", type=Path,
                        default=Path(os.environ.get("HERMES_AGENT_ROOT", Path.home() / ".hermes/hermes-agent")))
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without -O: the gateway suite uses assertions")
    if (args.hermes_root / "hermes_bootstrap.py").is_file():
        sys.path.insert(0, str(args.hermes_root))
        import hermes_bootstrap  # noqa: F401
    sys.path.insert(0, str(ROOT))
    sys.path.insert(0, str(ROOT / "tests"))
    if args.suite == "gateway":
        import test_gateway
        test_gateway.main()
    else:
        import unittest
        suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"))
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        if not result.wasSuccessful() or not result.testsRun:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
