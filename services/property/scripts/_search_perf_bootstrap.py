from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT), str(ROOT / "services/user"), str(ROOT / "services/property"), str(ROOT / "scripts")]
