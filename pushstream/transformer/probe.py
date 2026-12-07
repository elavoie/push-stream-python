class Probe:
    def __init__(self, label=None):
        self.closed = False
        self.ended = False
        self.error = None
        self.paused = True
        self.pending = False
        self.source = None
        self.sink = None

        self._label = '' if label is None else label

    def abort(self):
        self.ended = True
        print(f"probe({self._label}).abort() source.ended=={self.source.ended}")
        if not self.source.ended:
            self.source.abort()

    def close(self, err=None):
        self.closed = True
        print(f"probe({self._label}).close({'' if err is None else err}) sink.closed=={self.sink.closed}")
        if not self.sink.closed:
            self.sink.close(err)

    def pipe(self, sink):
        self.sink = sink
        sink.source = self

    def resume(self):
        self.paused = self.sink.paused
        print(f"probe({self._label}).resume(): sink.paused=={self.sink.paused} source.ended=={self.source.ended} source.pending=={self.source.pending}")
        if not self.paused and not self.source.ended:
            self.source.resume()
        self.pending = self.source.pending
        print(f"probe({self._label}).resume() return: source.ended=={self.source.ended} source.pending=={self.source.pending} ")

    def write(self, value):
        print(f"probe({self._label}).write({value})")
        self.sink.write(value)
        self.paused = self.sink.paused
        if self.source.pending:
            self.pending = not self.sink.paused

        print(f"probe({self._label}).write({value}) return: sink.paused=={self.sink.paused} source.pending=={self.source.pending}")
