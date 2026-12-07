from .pipeline import Pipeline
from .errors import *

def terminated(m):
    if hasattr(m, 'ended') and not m.ended:
        return False

    if hasattr(m, 'closed') and not m.closed:
        return False

    return True

def push(*params, loop=None):
    m = params[0]
    if isinstance(m, type):
        raise PushError(f"expected a class instance but {m} " +
                        f"is a class", m)

    if not isinstance(m, Pipeline):
        p = Pipeline(m, m)
    else:
        p = m

    for sink in params[1:]:
        if isinstance(sink, type):
            raise PushError(f"expected a class instance but {sink} " +
                            f"is a class", m)
        p.pipe(sink)

    # If we have a complete pipeline
    if p.complete:
        if p.sync:
            p.resume()
        else:
            import asyncio
            try:
                loop = asyncio.get_running_loop()
                raise PushError(f"Nested call to async pushstream pipeline " +
                                f"is not supported. Use only synchronous " +
                                f"modules or move the asynchronous behaviour " +
                                f"to the calling pipeline.", p)
            except RuntimeError as e:
                asyncio.run(p.start(loop))

        failed = []
        for m in p.items():
            if not m.error is None:
                failed.append(m)

        if len(failed) == 1:
            raise failed[0].error
        elif len(failed) > 1:
            raise PushError(f"The following modules failed: " + 
                            "\n".join([ f"{m}: {m.error}" for m in failed ]), 
                            failed, p)

        nonterminated = [ m for m in p.items() if not terminated(m) ]

        if len(nonterminated) > 0:
            raise PushError(f"The following module(s) did not terminate: " +
                             "\n".join([ 
                                    f"{m} { "not ended" if hasattr(m, "ended") and \
                                            not m.ended else "" } " +
                                    f"{ "not closed" if hasattr(m, "closed") and \
                                        not m.closed else "" }" \
                                    for m in nonterminated ]), 
                            nonterminated,
                            p)

    return p
