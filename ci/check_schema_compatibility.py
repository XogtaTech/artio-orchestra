#!/usr/bin/env python3
"""The gate's schema compatibility check.

The check itself is part of the product (`artio-orchestra schema validate`
runs it), so it lives in the CLI package; this keeps the path ci/check.sh and
anyone's habit call.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))

from artio_orchestra_cli.schema_compatibility import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
