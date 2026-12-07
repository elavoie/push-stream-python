from pushstream.errors import *
from .transformer import Transformer

class AfterCloseError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class AfterClose(Transformer):
    def __init__(self, f):
        if not callable(f):
            raise OnCloseError(f"Invalid callable {f}")

        super().__init__()
        self._f = f

    def close(self, err=None):
        super().close(err)
        self._f(self)
