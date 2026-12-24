"""Windows process counters sampled by the parent without extra packages."""
import ctypes as c
from ctypes import wintypes as w


class Counters(c.Structure):
    _fields_ = [("size",w.DWORD),("faults",w.DWORD)] + [
        (key,c.c_size_t) for key in "peak rss pp p np n swap high".split()]


def memory():
    buf = (c.c_ulonglong*8)()
    buf[0] = c.sizeof(buf)
    if not c.windll.kernel32.GlobalMemoryStatusEx(c.byref(buf)):
        raise c.WinError()
    return dict(total=buf[1],available=buf[2])


def sample(proc=None):
    handle = w.HANDLE(int(proc._handle) if proc else -1)
    values = Counters()
    values.size = c.sizeof(values)
    if not c.windll.psapi.GetProcessMemoryInfo(handle,c.byref(values),values.size):
        raise c.WinError()
    fields = [c.c_ulonglong() for _ in range(4)]
    if not c.windll.kernel32.GetProcessTimes(handle,*(c.byref(v) for v in fields)):
        raise c.WinError()
    return values.rss, values.peak, (fields[2].value+fields[3].value)/1e7

if __name__ == "__main__":
    import json
    import os
    import runpy
    import sys
    import threading
    from pathlib import Path
    from m14.run import space

    path, module = sys.argv[1:3]
    sys.argv = sys.argv[2:]
    done = threading.Event()
    samples = []

    def watch():
        while not done.wait(.1):
            if min(space().values()) < 5*2**30:
                os._exit(75)
            samples.append(sample()[0])

    thread = threading.Thread(target=watch, daemon=True)
    thread.start()
    try:
        runpy.run_module(module,run_name="__main__",alter_sys=True)
    finally:
        done.set()
        thread.join()
        current,peak,cpu = sample()
        samples.append(current)
        Path(path).write_text(json.dumps([samples,peak,cpu]))
