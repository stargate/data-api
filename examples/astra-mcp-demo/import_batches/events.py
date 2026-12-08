"""Append one complete event per line so the live display can follow multiple writers."""

import fcntl
import json
from pathlib import Path
import time


def emit(path, kind, **fields):
    line = json.dumps({"time": time.time(), "kind": kind, **fields}, ensure_ascii=False)
    with Path(path).open("a", encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        stream.write(line + "\n")
        stream.flush()


def read_events(path):
    with Path(path).open(encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_SH)
        return [json.loads(line) for line in stream if line.strip()]
