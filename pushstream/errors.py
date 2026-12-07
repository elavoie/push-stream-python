class PushStreamError(Exception):
    def __init__(self, message):
        super().__init__(message)

class AbortError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class AppendError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class CloseError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class PipelineError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class PipeError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class PrependError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class PushError(PushStreamError):
    def __init__(self, message, failed, pipeline=None):
        super().__init__(message)
        self.failed = failed
        self.pipeline = pipeline

class ResumeError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class StartError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)

class WriteError(PushStreamError):
    def __init__(self, message):
        super().__init__(message)
