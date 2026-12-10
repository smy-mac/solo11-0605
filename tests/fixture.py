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

    def pause(name):
        (home/name).touch()
        while not (home/'resume').exists():
            time.sleep(.005)

    def hook(current):
        if current != phase:
            return
        if phase.startswith('backup'):
            # One-shot private gate: the backup runs on a connection thread without
            # a writer supervision guard, so a long pause never trips write deadlines
            # and never shares a barrier file with apply/compact publications.
            gate = home/'arm-backup'
            if gate.exists():
                gate.unlink()
                pause('backup-barrier' if phase == 'backup_before_root'
                      else 'backup-durable-barrier')
        elif (home/'arm').exists():
            pause('barrier')


    if phase == 'read':
        original = Engine._read

        def read(self, generation, number, metrics=None):
            if (metrics is not None and (home/'arm').exists()
                    and threading.current_thread().name != 'MainThread'):
                pause('barrier')
            return original(self, generation, number, metrics)

        Engine._read = read
    if transport == 'storage':
        return run(directory, home, hook)
    return serve(directory, 0, engine_options={'hook': hook})


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
