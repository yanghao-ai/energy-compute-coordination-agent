import sys
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parents[1]
for _d in (str(_SCRIPTS_DIR), str(_SCRIPTS_DIR / 'lib')):
    if _d not in sys.path:
        sys.path.insert(0, _d)
