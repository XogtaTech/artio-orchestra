"""Command-line tools for Artio Orchestra operators and developers."""

import artio_orchestra_core.legacyenv  # noqa: F401  (first: maps RAAGA_* before anything reads it)

from artio_orchestra_cli.app import main

__all__ = ["main"]