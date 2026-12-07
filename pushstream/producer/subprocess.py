from pushstream.pipeline import Pipeline
from .empty import Empty
from pushstream.transformer import Subprocess as _Subprocess

class Subprocess(Pipeline):
    def __init__(self, *args):
        super().__init__(Empty())
        self.pipe(_Subprocess(*args))
