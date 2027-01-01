"""The local QMP connection used by the Windows smoke test."""
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
import time


class QMPError(RuntimeError):
    pass


class QMP:
    def __init__(self, path):
        self.path = Path(path)
        self.socket = socket.socket(socket.AF_UNIX)
        self.socket.settimeout(8)
        try:
            # Resolve the directory through a short name for Linux sockaddr_un.
            fd = os.open(self.path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                self.socket.connect(f"/proc/self/fd/{fd}/{self.path.name}")
            finally:
                os.close(fd)
            self.stream = self.socket.makefile("rb")
            if "QMP" not in self.read():
                raise QMPError("missing QMP greeting")
            self.call("qmp_capabilities")
        except BaseException:
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        if hasattr(self, "stream"):
            self.stream.close()
        self.socket.close()

    def read(self):
        line = self.stream.readline()
        if not line:
            raise QMPError("QMP socket closed")
        return json.loads(line)

    def call(self, command, **arguments):
        request = {"execute": command, "arguments": arguments}
        self.socket.sendall(json.dumps(request).encode() + b"\r\n")
        while True:
            reply = self.read()
            if "error" in reply:
                raise QMPError(f"{command}: {reply['error']['desc']}")
            if "return" in reply:
                return reply["return"]

    def keys(self, *codes):
        self.call("send-key", keys=[{"type": "qcode", "data": code} for code in codes],
                  **{"hold-time": 25})
        # Let the guest receive the key release before sending another key.
        time.sleep(0.08)

    def type_text(self, text):
        if any(not (" " <= char <= "~") for char in text):
            raise ValueError("type requires printable ASCII and a US keyboard layout")
        for char in text:
            self.type_char(char)

    def type_char(self, char):
        shifted = dict(zip("~!@#$%^&*()_+{}|:\"<>?",
                           "grave 1 2 3 4 5 6 7 8 9 0 minus equal bracket_left bracket_right backslash semicolon apostrophe comma dot slash".split()))
        ordinary = dict(zip("`-=[]\\;',./ ",
                            "grave minus equal bracket_left bracket_right backslash semicolon apostrophe comma dot slash spc".split()))
        if char.isupper():
            self.keys("shift", char.lower())
        elif char in shifted:
            self.keys("shift", shifted[char])
        else:
            self.keys(ordinary.get(char, char))

    def screenshot(self, path):
        path = Path(path).absolute()
        self.call("screendump", filename=str(path), format="png")
        return path

    def click(self, x, y):
        with TemporaryDirectory(dir=self.path.parent) as scratch:
            frame = self.screenshot(Path(scratch) / "frame.png")
            with frame.open("rb") as stream:
                header = stream.read(24)
        width = int.from_bytes(header[16:20], "big")
        height = int.from_bytes(header[20:24], "big")
        if not (width > 1 and height > 1 and 0 <= x < width and 0 <= y < height):
            raise ValueError(f"click ({x}, {y}) is outside the {width}x{height} screen")
        self.call("input-send-event", events=[
            {"type": "abs", "data": {"axis": axis, "value": pos * 32767 // (size - 1)}}
            for axis, pos, size in (("x", x, width), ("y", y, height))
        ])
        time.sleep(0.12)
        for down in (True, False):
            self.call("input-send-event", events=[
                {"type": "btn", "data": {"down": down, "button": "left"}},
            ])
            time.sleep(0.08)
