from pushstream.pipeline import Pipeline
from .collect import Collect
from pushstream.transformer import Subprocess as _Subprocess

class Subprocess(Pipeline):
    def __init__(self, *args):
        super().__init__(_Subprocess(*args))
        self.pipe(Collect())
