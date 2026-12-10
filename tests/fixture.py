"""Test-only process entry for deterministic I/O barriers."""
from pathlib import Path
import sys
import threading
import time

from ranked_multiset_pages.service import serve
from ranked_multiset_pages.store import Engine
from tests.storage_transport import run


def directory_bytes(directory):
    return sum(path.stat().st_size for path in Path(directory).iterdir())


def main(directory, home, phase, transport):
    home = Path(home)
    phases = set(phase.split(','))

    def pause(current):
        (home/'barrier').touch()
        generic = home/'resume'
        specific = home/f'resume-{current}'
        while not generic.exists() and not specific.exists():
            time.sleep(.005)

    def hook(current):
        if current == 'publish_temp_present':
            # Deterministic sample while ROOT.tmp exists beside both gens.
            (home/'peak-probe').write_text(str(directory_bytes(directory)))
        if current in phases and (home/'arm').exists():
            pause(current)

    if phase == 'read':
        original = Engine._read

        def read(self, generation, number, metrics=None):
            if (metrics is not None and (home/'arm').exists()
                    and threading.current_thread().name != 'MainThread'):
                pause('read')
            return original(self, generation, number, metrics)

        Engine._read = read
    if transport == 'storage':
        return run(directory, home, hook)
    return serve(directory, 0, engine_options={'hook': hook})


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
