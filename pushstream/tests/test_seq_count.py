from pushstream import push
from pushstream.producer import Values
from pushstream.transformer import Probe, AsyncMap, Map
from pushstream.consumer import Count

async def f(x):
    return x

def g(x):
    print(x) 
    return x

n = 2
p = push(Values(i for i in range(n)),
         Probe(1),
         Count())

print(p[-1].count)
