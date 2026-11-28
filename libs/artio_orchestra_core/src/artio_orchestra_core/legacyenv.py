"""Accept the variable names from before the Artio rename.

Before release this product was called Raaga and its variables were RAAGA_*.
Importing this module copies each RAAGA_X that has no ARTIO_ORCHESTRA_X beside
it across, with a one-line warning so the deployment gets updated. Every
package's __init__ imports it first, before any module reads the environment.
"""

import os
import sys

_OLD, _NEW = "RAAGA_", "ARTIO_ORCHESTRA_"


def copy_legacy_env() -> None:
    for name, value in list(os.environ.items()):
        if not name.startswith(_OLD):
            continue
        target = _NEW + name[len(_OLD):]
        if target in os.environ:
            continue
        os.environ[target] = value
        print(f"warning: {name} is deprecated and will be removed; set {target} instead", file=sys.stderr)


copy_legacy_env()
