from pushstream.errors import *
from .transformer import Transformer

class TakeError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class Take(Transformer):
    def __init__(self, n):
        if type(n) != int or n < 0:
            raise TakeError(f"Invalid number to take {n}, " + 
                            f"should be a positive integer.")

        super().__init__()
        self._n = n
        self._i = 0
    
    def resume(self):
        if self._i >= self._n:
            self.close()
        else:
            super().resume()

    def write(self, value):
        if self._i < self._n:
            self._i += 1
            self.sink.write(value)
            self.paused = self.sink.paused
            if self.source.pending:
                self.pending = not self.sink.paused

        if self._i >= self._n:
            self.close()

