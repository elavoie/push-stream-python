import asyncio
import re
from pushstream.errors import *

class SubprocessError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class SubprocessProtocol(asyncio.SubprocessProtocol):
    def __init__(self, transformer):
        self.transformer = transformer

        self.transport = None
        self.stdin = None
        self.stdout = None
        self.stderr = None
        self.exited = False
        self.errbuffer = bytearray()

    def connection_made(self, transport):
        #print(f"connection made to process executing {self.transformer._cmd}: {transport}")
        self.transport = transport

        self.stdin=transport.get_pipe_transport(0)
        self.stdout=transport.get_pipe_transport(1)
        self.stderr=transport.get_pipe_transport(2)

        if self.transformer.closed and not self.stdin.is_closing():
            self.stdin.close()

        if self.transformer.sink is None or \
               self.transformer.sink.paused or \
               self.transformer.sink.closed:
            self.stdout.pause_reading()

        assert not self.transformer.source is None
        self.transformer.paused = False
        self.transformer.source.resume()

    def pipe_connection_lost(self, fd, exc):
        """ If exc is None, EOF received, otherwise
            connection was aborted or closed by this side.
        """
        if fd == 2 and self.errbuffer != b'':
            #print(f"SubprocessProtocol error {exc}")
            stderr = bytes(self.errbuffer)

            if self.transformer._ignore_error is None or\
               not self.transformer._ignore_error.search(stderr):
                self.transformer.error = SubprocessError(f"Invalid command " +
                                                         f"{self.transformer._cmd}:"+ 
                                                         "\n" + stderr.decode('utf8'))

        if fd == 0 :
            self.transformer.closed = True

            if not self.transformer.source.ended:
                self.transformer.source.abort()

        if fd == 1:
            self.transformer.ended = True

            if not self.transformer.sink.closed:
                self.transformer.sink.close()

        #print(f"pipe connection lost {fd} {exc} to cmd {self.transformer._cmd}")
        self.check_for_exit()

    def pipe_data_received(self, fd, data):
        if fd == 1:
            self.transformer.sink.write(data)
            if self.transformer.sink.paused:
                #print(f"pipe_data_received pausing stdout")
                self.stdout.pause_reading()
                self.transformer.pending = not self.transformer.sink.paused
        elif fd == 2:
            self.errbuffer.extend(data)

    def process_exited(self):
        #print(f"process with cmd {self.transformer._cmd} exited")
        self.exited = True
        self.check_for_exit()

    def check_for_exit(self):
        if self.exited and \
           self.stdin.is_closing() and \
           self.stdout.is_closing() and \
           self.stderr.is_closing():

            if not self.transformer._exit_future.done():
                self.transformer._exit_future.set_result(True)

class Subprocess:
    """
        Incrementally returns the standard output of the command run.  The
        outputs are bytes and each value written may contain multiple lines.

        Does not guarantee alignment on newlines. To align automatically
        and remove the newline characters, pipe the output into Splitlines().

        If `ignore_error` is provided as byte-encoded re.Pattern, do not
        set a SubprocessError on `self.error` when the standard error
        matches the pattern.
    """
    def __init__(self, 
                 cmd, 
                 ignore_error : 're.Pattern' = None, 
                 **kwargs):
        self._exit_future = None
        self._protocol = SubprocessProtocol(self)
        self._cmd = cmd
        self._kwargs = kwargs

        if not ignore_error is None and \
           not isinstance(ignore_error, re.Pattern): 
               raise SubprocessError(f"Invalid 'ignore_error' option " +
                                     f"{ignore_error}, expected a " +
                                     f"byte-encoded regular expression pattern")
        self._ignore_error = ignore_error

        # Push stream protocol
        self.closed = False
        self.ended = False
        self.error = None
        self.paused = True
        self.pending = False
        self.source = None
        self.sink = None

    async def start(self, loop=None):
        """ Should return a future with value None if terminated correctly, 
            or an instance of PStreamError otherwise.
        """
        if loop is None:
            loop = asyncio.get_running_loop()
        self._exit_future = asyncio.Future(loop=loop)
        await loop.subprocess_exec(lambda: self._protocol, *self._cmd, **self._kwargs)
        return self._exit_future

    def abort(self):
        self.ended = True
        if not self._protocol.transport.is_closing():
            self._protocol.transport.close()
        self.pending = False

        self.closed = True
        if not self.source.ended:
            self.source.abort()

    def close(self, err=None):
        #print(f'subprocess({self._cmd}).close({err})')
        self.closed = True

        # The process may still have values
        # to output, only close stdout and stderr if an error
        # occurred
        if not err is None:
            self.ended = True
            if not self._protocol.transport.is_closing():
                self._protocol.transport.close()

            if not self.sink is None and not self.sink.closed:
                self.sink.close(err)
                
        if not self._protocol.stdin is None and \
           not self._protocol.stdin.is_closing():
            #print(f'subprocess({self._cmd}).close({err}): closing stdin')
            self._protocol.stdin.close()

    def pipe(self, sink):
        if not self.sink is None:
            raise PipeError(f"Cannot pipe sink {sink} to self {self}, " +
                            f"a sink is already connected.")
        else:
            self.sink = sink
            sink.source = self

    def resume(self):
        if self.sink is None:
            raise ResumeError(f"Cannot resume {self}, no sink is connected")

        self.paused = self.sink.paused
        #print(f"subprocess({self._cmd}).resume.paused = {self.paused}")
        if not self.paused and not self.ended:
            self._protocol.stdout.resume_reading()
            self.pending = True

        # Source upstream will be resumed asynchronously
        # during 'SubprocessProtocol.connection_made()'.

    def write(self, value):
        # transport.write buffers values so never needs to pause
        self._protocol.stdin.write(value)

