"""Test-only process entry for deterministic I/O barriers."""
from pathlib import Path
import sys
import threading
import time

from ranked_multiset_pages.service import serve
from ranked_multiset_pages.store import Engine
from tests.storage_transport import run


def main(directory, home, phase, transport):
    home = Path(home)

    def pause():
        (home/'barrier').touch()
        while not (home/'resume').exists():
            time.sleep(.005)

    def hook(current):
        if current == phase and (home/'arm').exists():
            pause()

    if phase == 'read':
        original = Engine._read

        def read(self, generation, number, metrics=None):
            if (metrics is not None and (home/'arm').exists()
                    and threading.current_thread().name != 'MainThread'):
                pause()
            return original(self, generation, number, metrics)

        Engine._read = read
    if transport == 'storage':
        return run(directory, home, hook)
    return serve(directory, 0, engine_options={'hook': hook})


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
