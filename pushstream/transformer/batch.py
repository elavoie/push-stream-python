from pushstream.errors import PushStreamError
from .transformer import Transformer

class BatchError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class Batch(Transformer):
    """
        Collect values until either `max` is 
        reached, or the input is closed, then
        write all collected values as a list.
    """
    def __init__(self, max : int = None):
        super().__init__()
        if not max is None and not isinstance(max, int):
            raise BatchError(f"Invalid max batch size value {max}, " +
                             f"expected an integer or None (infinity)")
        self._max = max
        self._buffer = []

    def abort(self):
        self._buffer = []
        super().abort()

    def close(self, err=None):
        self.closed = True

        if not self.source is None and not self.source.ended:
            self.source.abort()

        # Only close downstream if an error occurred 
        # or we have no more values to write
        if not err is None or len(self._buffer) == 0:
            self.ended = True
            self.pending = False

            if not self.sink is None and not self.sink.closed:
                self.sink.close(err)

        elif self.pending:
            # We must resume otherwise no one else will
            self.resume()


    def resume(self):
        if not self.closed:
            self.paused = self.sink.paused

        # We might be resumed by the sink
        # while the buffer is full
        if not self._max is None and \
           len(self._buffer) >= self._max:
            buf = self._buffer
            self._buffer = []
            self.sink.write(buf)

        if not self.ended:
            if not self.source.ended and \
               not self.source.pending:
               self.source.resume()

            self.pending = (self.source.pending or self.pending) and\
                           not self.sink.paused

        # We might resume ourselves during a 
        # close or resume here when the source
        # has no more values 
        if self.source.ended:
            if not self.sink.closed and \
               not self.sink.paused and \
               len(self._buffer) > 0: 
                buf = self._buffer
                self._buffer = []
                self.sink.write(buf)

            if self.ended: # We have been aborted during the write
                return

            if len(self._buffer) == 0:
                self.abort()

    def write(self, x):
        self._buffer.append(x)

        if not self.sink.paused and not self.ended and \
           not self._max is None and \
           len(self._buffer) >= self._max:
            buf = self._buffer
            self._buffer = []
            self.sink.write(buf)

        self.paused = self.sink.paused and \
                      not self._max is None and \
                      len(self._buffer) >= self._max

        if self.source.pending:
            self.pending = not self.sink.paused
