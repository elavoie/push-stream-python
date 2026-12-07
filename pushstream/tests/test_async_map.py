import asyncio
import random
from pushstream import push 
from pushstream.producer import Values
from pushstream.producer import Subprocess as SubprocessP
from pushstream.transformer import Probe, Flatten, Take, AsyncMap, Splitlines, Map, AsyncMap2
from pushstream.consumer import Collect

async def f(x): 
    await asyncio.sleep(random.randint(0,3))
    return x

async def g(x): 
    await asyncio.sleep(random.randint(0,3))
    return x

async def noop(x): 
    return x

p = push(Values(range(3)),
         Probe('before'),
         AsyncMap2(noop),
         Probe('after'),
         Collect(close=print))
