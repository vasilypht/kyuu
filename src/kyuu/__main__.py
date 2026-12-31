"""Lets ``python -m kyuu`` work like the ``kyuu`` command."""

import sys

from .cli import main

sys.exit(main())
