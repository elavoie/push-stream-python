import time
from pushstream.errors import *

class CollectError(PushStreamError):
    def __init__(self, message):
        super().__init__(self, message)

class Collect:
    def __init__(self, f=None, close=None):
        self.closed = False
        self.error = None
        self.paused = False
        self.source = None

        if not f is None and not callable(f):
            raise CollectError(f"Invalid argument f {f}, " +
                               f"expected a callable.")

        if not close is None and not callable(close):
            raise CollectError(f"Invalid argument close {close} " +
                               f"expected a callable.")

        self._f = f
        self._close = close
        self.values = []

    def close(self, err=None):
        self.closed = True
        self.error = err
        
        if not self.source is None and not self.source.ended:
            self.source.abort()

        if not self._close is None:
            self._close(err, self.values)

    def write(self, x):
        if not self._f is None:
            self._f(x)
        self.values.append(x)
