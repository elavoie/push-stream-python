from pushstream.errors import *

class Empty:
    def __init__(self):
        self.ended = False
        self.error = None
        self.pending = False
        self.sink = None

    def abort(self):
        self.ended = True

        if not self.sink is None and not self.sink.closed:
            self.sink.close()

    def pipe(self, sink):
        if not self.sink is None:
            raise PipeError(f"Cannot pipe sink {sink} to self {self}, " +
                            f"a sink is already connected.")
        else:
            self.sink = sink
            self.sink.source = self

    def resume(self):
        if self.sink is None:
            raise ResumeError(f"Cannot resume {self}, sink is not connected")

        self.ended = True
        if not self.sink is None and not self.sink.closed:
            self.sink.close()
