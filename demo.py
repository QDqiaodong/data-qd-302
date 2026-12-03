import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from sequence import Allocator, Exhausted, Issuer


def exercise(path):
    Allocator(path, ceiling=7)
    script = ('import os, sys; from sequence import Allocator, Issuer; '
              'a=Issuer(Allocator(sys.argv[1], ceiling=7), 4); print(a.issue(), flush=True); os._exit(12)')
    crashed = subprocess.run([sys.executable, '-B', '-c', script, str(path)], capture_output=True,
                             text=True, timeout=5, cwd=Path(__file__).resolve().parent)
    assert (crashed.returncode, crashed.stdout.strip()) == (12, '1'), crashed
    restarted = Issuer(Allocator(path, ceiling=7), 4)
    remaining = tuple(restarted.issue() for _ in range(3))
    try:
        restarted.issue()
    except Exhausted:
        return remaining
    raise AssertionError('sequence wrapped')


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'ids.db') == (5, 6, 7)
        print('terminated_after=1 skipped=2,3,4 issued=5,6,7 exhausted=true')
