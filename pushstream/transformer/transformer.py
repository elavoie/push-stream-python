from pushstream.errors import *

class TransformerError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class Transformer:
    def __init__(self):
        self.closed = False
        self.ended = False
        self.error = None
        self.paused = True
        self.pending = False
        self.sink = None
        self.source = None

    def abort(self):
        self.ended = True
        if not self.sink is None and not self.sink.closed:
            self.sink.close()

        self.closed = True
        if not self.source is None and not self.source.ended:
            self.source.abort()

    def close(self, err=None):
        self.closed = True
        if not self.source is None and not self.source.ended:
            self.source.abort()
        
        self.ended = True
        if not self.sink is None and not self.sink.closed:
            self.sink.close(err)

    def pipe(self, sink):
        if not self.sink is None:
            raise PipeError(f"Cannot pipe sink {sink} to self {self}, " +
                            f"a sink is already connected.")
        else:
            self.sink = sink
            sink.source = self

    def resume(self):
        self.paused = self.sink.paused

        if self.source is None:
            raise ResumeError(f"Cannot resume source from self {self}, " +
                              f"no source is connected.")

        if self.sink is None:
            raise ResumeError(f"Cannot resume from self {self}, " +
                              f"no sink is connected.")

        self.source.resume()
        self.pending = self.source.pending

    def write(self, value):
        self.sink.write(value)
        self.paused = self.sink.paused
        if self.source.pending:
            self.pending = not self.sink.paused
