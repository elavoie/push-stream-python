from collections import deque
from collections.abc import Sized
from .transformer import Transformer

class Flatten(Transformer):
    def __init__(self):
        super().__init__()

        self._buffer = deque()

    def abort(self):
        # Clear pending values
        self._buffer = deque()
        super().abort()

    def close(self, err=None):
        self.closed = True
        self.error = err
        if not self.source is None and not self.source.ended:
            self.source.abort()

        # Only close downstream if an error occurred 
        # or we have not more values to write
        if not err is None or len(self._buffer) == 0:
            self.ended = True
            self.pending = False

            if not self.sink is None and not self.sink.closed:
                self.sink.close(err)

    def resume(self):
        while not self.sink.closed and \
              not self.sink.paused and \
              len(self._buffer) > 0:
            self.sink.write(self._buffer.popleft())

        if self.ended: # We have been aborted during the write
            return

        if not self.sink.closed:
            self.paused = self.sink.paused or len(self._buffer) > 0

        if len(self._buffer) == 0 and self.source.ended:
            self.abort()
        elif not self.paused and not self.source.pending:
            self.source.resume()
            self.pending = self.source.pending

    def write(self, x):
        values = iter(x)

        # Fast case, no buffering
        if not self.ended and \
           not self.sink.paused and \
           len(self._buffer) == 0:

            for x in values:
                self.sink.write(x)

                if self.ended or self.sink.paused:
                    break

            if self.ended:
                return

            if self.sink.paused:
                self.paused = True

            if self.source.pending:
                self.pending = not self.sink.paused

        # Buffer  values not written during fast case
        # or buffer all values if the fast case could
        # not be taken
        self._buffer.extend(x for x in values)
        self.resume()
