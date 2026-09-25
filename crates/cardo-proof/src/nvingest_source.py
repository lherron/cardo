"""Wake-only file watcher for the nvingest proof provider.

The first stdin line is binding config. The pipe stays open; EOF ends the
watcher, including when its host is killed without a cleanup callback.
"""

import json
import os
import select
import sys


config = json.loads(sys.stdin.readline())
path = config["path"]


def stamp():
    try:
        state = os.stat(path)
        return (state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns)
    except FileNotFoundError:
        return None


previous = stamp()
# Close the gap between the supervisor's start wake and the watcher's first
# stat: a change in that interval must get a second catch-up run.
sys.stdout.write('{"wake":{}}\n')
sys.stdout.flush()
while True:
    readable, _, _ = select.select([sys.stdin], [], [], 0.05)
    if readable and not sys.stdin.read(1):
        break
    current = stamp()
    if current != previous:
        sys.stdout.write('{"wake":{}}\n')
        sys.stdout.flush()
        previous = current
