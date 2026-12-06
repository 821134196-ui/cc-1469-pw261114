"""Allow ``python3 -m msgpush``."""

import sys

from .cli import main

sys.exit(main())
