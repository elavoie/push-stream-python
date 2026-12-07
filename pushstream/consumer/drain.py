from pushstream.errors import *

class DrainError(PushStreamError):
    def __init__(self, message):
        super().__init__(self, message)

class Drain:
    def __init__(self, f=None, close=None):
        self.closed = False
        self.error = None
        self.paused = False
        self.source = None

        self._f = f
        self._close = close

    def close(self, err=None):
        self.closed = True
        self.error = err

        if not self.source is None and not self.source.ended:
            self.source.abort()

        if not self._close is None:
            self._close(err)

    def write(self, x):
        if not self._f is None:
            self._f(x)
