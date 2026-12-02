"""Punto de entrada CLI para `python -m olap.extract`."""

import sys

from .extractor import main

if __name__ == "__main__":
    sys.exit(main())
