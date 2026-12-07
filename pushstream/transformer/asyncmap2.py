import asyncio

from pushstream.errors import *
from .transformer import Transformer

class AsyncMapError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class AsyncMap(Transformer):
    def __init__(self, f):
        if not callable(f):
            raise AsyncMapError(f"Invalid callable {f}")

        super().__init__()
        self._f = f
        self._loop = None
        self._task = None
        self._exit_future = None
        self._next = None

    async def start(self, loop=None):
        """ Should return a future with value None if terminated correctly, 
            or an instance of PStreamError otherwise.
        """
        if loop is None:
            loop = asyncio.get_running_loop()
        self._loop = loop

        self._next = self._loop.create_future()

        m = self
        async def runner():
            while True:
                if m._next is None:
                    if not m.ended:
                        m._task = None
                        m.abort()
                    return

                try:
                    y = await m._f(await m._next)
                except Exception as e:
                    m.error = e
                    m._task = None
                    m.abort()
                    return

                m.sink.write(y)
                if m.ended: 
                    return

                if m.closed and not m.ended:
                    m.abort()
                    return

                m._next = m._loop.create_future()

                if not m.sink.closed and\
                   (m.sink.paused or m.paused):
                    m.pending = not m.sink.paused

                if not m.source.ended and\
                   not m.source.pending and\
                   not m.sink.closed:
                    m.paused = m.sink.paused

                if not m.paused and\
                   not m.sink.closed and\
                   not m.sink.paused:
                    m.source.resume()

        self._task = self._loop.create_task(runner())
        self._exit_future = asyncio.Future(loop=self._loop)
        return self._exit_future

    def abort(self):
        if not self._task is None:
            self._task.cancel()
            self._task = None

        if not self._next is None:
            if not self._next.done():
                self._next.cancel()
            self._next = None

        super().abort()

        if self.source.ended and\
           self.closed and\
           self.sink.closed and\
           self.ended and\
           not self._exit_future.done():
            self._exit_future.set_result(True)

    def close(self, err=None):
        if not err is None or self._task is None: 
            if not self._task is None:
                self._task.cancel()
                self._task = None

            if not self._next is None:
                if not self._next.done():
                    self._next.cancel()
                self._next = None

            super().close(err)

            if self.source.ended and\
               self.closed and\
               self.sink.closed and\
               self.ended and\
               not self._exit_future.done():
                self._exit_future.set_result(True)
        else:
            self.closed = True
            if not self.source is None and not self.source.ended:
                self.source.abort()

            # We have a pending task, wait until it
            # finishes to close downstream
            if not self._next is None:
                if not self._next.done():
                    self._next.cancel()
                self._next = None

    def resume(self):
        self.paused = False
        self.source.resume()
        self.pending = not self.ended and (self.source.pending or \
                                           not self._task is None)

    def write(self, value):
        self.paused = True
        self._next.set_result(value)
        self.pending = True

