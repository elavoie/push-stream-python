from pushstream.errors import *

class Values:
    def __init__(self, it=[]):
        self._it = iter(it)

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

        while not self.sink.paused and \
              not self.sink.closed and \
              not self.ended: 
            try:
                self.sink.write(self._it.__next__())
            except StopIteration:
                self.ended = True

        if self.ended and not self.sink.closed:
            self.sink.close()
