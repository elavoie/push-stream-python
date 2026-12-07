from pushstream.errors import *
from .transformer import Transformer

class MapError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class Map(Transformer):
    def __init__(self, f):
        if not callable(f):
            raise MapError(f"Invalid callable {f}")

        super().__init__()
        self._f = f

    def write(self, value):
        self.sink.write(self._f(value))
        self.paused = self.sink.paused
        if self.source.pending:
            self.pending = not self.sink.paused
