import pushstream
from pushstream import push
from pushstream.pipeline import Pipeline
from .transformer import Transformer
from . import Map, Flatten, Probe

class Parser(Transformer):
    def __init__(self):
        super().__init__()
        self._buffer = None

    def abort(self):
        self._buffer = None
        super().abort()

    def close(self, err=None):
        self.closed = True

        if not self.source is None and not self.source.ended:
            self.source.abort()

        # Only close downstream if an error occurred 
        # or we have not more values to write
        if not err is None or self._buffer is None:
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

        if not self.source.ended and not self.source.pending:
           self.source.resume()
           self.pending = self.source.pending

        if self.source.ended:
            if not self.sink.closed and \
               not self.sink.paused and \
               not self._buffer is None:
                buf = self._buffer
                self._buffer = None
                self.sink.write([buf])

            if self.ended: # We have been aborted during the write
                return

            if self._buffer is None:
                self.abort()

    def write(self, x):
        end = x[-1:]

        if self._buffer is None:
            if end == b'\r' or end == b'\n': 
                y = x.splitlines()
            else:
                lines = x.splitlines()
                self._buffer = lines[-1]
                y = lines[:-1]
        else:
            if end == b'\r' or end == b'\n': 
                buf = self._buffer
                self._buffer = None
                y = (buf + x).splitlines()
            else:
                lines = x.splitlines()
                buf = self._buffer
                if len(lines) == 1:
                    # No newline yet
                    self._buffer = buf + x
                    y = []
                else:
                    self._buffer = lines[-1]
                    y = [ buf + lines[0] ] +  lines[1:-1]

        self.sink.write(y)
        self.paused = self.sink.paused
        if self.source.pending:
            self.pending = not self.sink.paused

class Splitlines(Pipeline):
    """ 
        Conceptually, this is equivalent to concatenating all bytes received
        and spliting on the universal newlines, i.e. either \n or \r, returning
        one item at a time.
    """
    def __init__(self, probe=False):
        super().__init__(Parser())

        if probe:
            self.pipe(Probe('splitlines'))

        self.pipe(Flatten())
