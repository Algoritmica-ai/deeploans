"""Regenerate the synthetic example and its interactive review report."""
from pathlib import Path
import subprocess
import sys

if __name__ == '__main__':
    base = Path(__file__).resolve().parent
    subprocess.run([sys.executable, str(base / 'normalize.py')], check=True, cwd=base)
    subprocess.run([sys.executable, str(base / 'build_report.py')], check=True, cwd=base)
