from pushstream.errors import *

class CountError(PushStreamError):
    def __init__(self, message):
        super().__init__(self, message)

class Count:
    def __init__(self):
        self.closed = False
        self.error = None
        self.paused = False
        self.source = None

        self.count = 0

    def close(self, err=None):
        self.closed = True
        self.error = err

        if not self.source is None and not self.source.ended:
            self.source.abort()

    def write(self, x):
        self.count += 1
