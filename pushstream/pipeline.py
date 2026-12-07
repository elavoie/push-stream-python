import inspect
from .errors import PipeError, StartError, AppendError

class Pipeline:

    usable: bool = True
    """
       `True` if `self` can be used in another
       pipeline, modified, or started. `False` otherwise.
    """

    def __init__(self, first, last=None):
        if isinstance(first, Pipeline):
            l = [ m for m in first.items() ]
            self._first = l[0]

            if not last is None:
                raise PipelineError(f"Cannot define 'last' when 'first' " +
                                    f"is a Pipeline")

            self._last = l[-1]
        else:
            self._first = first
            self._last = last if not last is None else first

        self.usable = True
        self._loop = None

    def __getitem__(self, key):
        if not isinstance(key, int):
            raise KeyError(f"Invalid key {key} to get item" +
                           f"on Pipeline {self}, expected an integer")

        return self.items()[key]

    @property
    def complete(self):
        return not hasattr(self._first, 'source') and not hasattr(self._last, 'sink')

    @property
    def sync(self):
        """ Are all modules synchronous?"""
        m = self._first
        while True:
            if hasattr(m, 'start'):
                return False

            if hasattr(m, 'sink'):
                m = m.sink
            else:
                return True

    def append(self, sink):
        """
           Connect `sink` to the last module.

           `sink` is a transformer or consumer, either
           as a module or pipeline.

            If `sink` is a `Pipeline`, it becomes unusable.
        """
        if isinstance(sink, type):
            raise AppendError(f"expected a class instance but {sink}" +
                              f"is a class")

        elif isinstance(sink, Pipeline):
            if not sink.usable:
                raise AppendError(f"cannot append after {self._last}, ", 
                                  f"pipeline {sink} " + 
                                  f"is unusable.")

            if not hasattr(sink._first, 'source'):
                raise AppendError(f"cannot append after {self._last}, "
                                  f"pipeline {sink} " +
                                  f"first module {sink._first} has " +
                                  f"no connectable input (source).")

            if not sink._first.source is None:
                raise AppendError(f"cannot append to {self._last}, " +
                                  f"pipeline {sink} " +
                                  f"first module {sink._first} is already " +
                                  f"connected to another module.")

            if not hasattr(self._last, 'sink'):
                raise AppendError(f"cannot append after {self._last}, "
                                  f"module has no connectable output (sink).")

            if not sink._last.sink is None:
                raise AppendError(f"cannot append after {self._last}, " +
                                  f"module's output (sink) is already " +
                                  f"connected to another module.")

            self._last.pipe(sink._first)
            self._last = sink._last
            sink._first = self._first
            sink.usable = False
        else:
            self._last.pipe(sink)
            self._last = sink
        return self

    def isconsumer(self):
        return not self._first is None and\
               hasattr(self._first, 'source') and\
               self._first.source is None and\
               not self.istransformer()

    def isproducer(self):
        return not self._last is None and\
               hasattr(self,_last, 'sink') and\
               self._last.sink is None and\
               not self.istransformer()

    def istransformer(self):
        return not self._first is None and\
               hasattr(self._first, 'source') and\
               self._first.source is None and\
               not self._last is None and\
               hasattr(self,_last, 'sink') and\
               self._last.sink is None

    def items(self):
        l = [self._first]
        n = self._first.sink
        while not n is None:
            l.append(n)
            if hasattr(n, 'sink') and not n.sink is None :
                n = n.sink
            else:
                break
        return l

    def pipe(self, sink):
        self.append(sink)

    def prepend(self, source):
        """
           Connect `source` to the first module.

           `source` is a transformer or producer, either
           as a module or pipeline.

            If `source` is a `Pipeline`, it becomes unusable.
        """
        if isinstance(source, type):
            raise PrependError(f"expected a class instance but {source}" +
                               f"is a class")

        elif isinstance(source, Pipeline):
            if not source.usable:
                raise PrependError(f"cannot prepend, pipeline {source} " + 
                                   f"is unusable.")

            source._last.pipe(self._first)
            self._first = source._first
            source._last = self._last
            source.usable = False
        else:
            source.pipe(self._first)
            self._first = source
        return self


    def resume(self):
        if not self.complete:
            raise PipelineResumeError(f"Cannot resume pipeline {self}, " +
                                      f"not complete.")

        if not self.usable:
            raise PipelineResumeError(f"cannot resume, pipeline {sink} " + 
                                      f"is unusable.")

        self._last.source.resume()

    async def start(self, loop=None):
        """ Start the pipeline asynchronously """
        if not self.usable:
            raise StartError(f"cannot start, pipeline {sink} " + 
                             f"is unusable.")

        import asyncio

        if loop is None:
            loop = asyncio.get_running_loop()
        self._loop = loop
        pending = []
        m = self._first
        while True:
            if hasattr(m, 'start'):
                if not inspect.iscoroutinefunction(m.start):
                    raise StartError(f"Invalid module {m}, " +
                                     f"start method is not async.")
                pending.append(await m.start(loop))

            if hasattr(m, 'sink'):
                m = m.sink
            else:
                break
        self.resume()
        await asyncio.gather(*pending)
        self._loop = None


