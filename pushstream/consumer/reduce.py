import time
from pushstream.errors import *

class ReduceError(PushStreamError):
    def __init__(self, message):
        super().__init__(self, message)

class Reduce:
    def __init__(self, reduce=None, acc=None, close=None):
        self.closed = False
        self.error = None
        self.paused = False
        self.source = None

        if not reduce is None and not callable(reduce):
            raise ReduceError(f"Invalid argument reduce {reduce}, " +
                               f"expected a callable.")

        if not close is None and not callable(close):
            raise ReduceError(f"Invalid argument close {close} " +
                               f"expected a callable.")

        self._reduce = reduce
        self._close = close
        self._acc = acc

    def close(self, err=None):
        self.closed = True
        self.error = err
        
        if not self.source is None and not self.source.ended:
            self.source.abort()

        if not self._close is None:
            self._close(err, self._acc)

    def write(self, x):
        self._acc = self._reduce(self._acc, x)
