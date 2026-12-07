from pushstream.errors import *
from .transformer import Transformer

class Filter(Transformer):
    def __init__(self, f):
        if not callable(f):
            raise MapError(f"Invalid callable {f}")

        super().__init__()
        self._f = f

    def write(self, value):
        if self._f(value):
            self.sink.write(value)

        self.paused = self.sink.paused
        if self.source.pending:
            self.pending = not self.sink.paused
