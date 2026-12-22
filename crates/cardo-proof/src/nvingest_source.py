"""Watches the file `nvingest_worker.py` tails. It sends a wake at start and on
each change, and never the data.

It proves that a source process can wake a feed. The first line on stdin is
the feed's config. The pipe then stays open, and its end stops the watcher,
even when the kernel is killed.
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
