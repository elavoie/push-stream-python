from pushstream import push
from pushstream.producer import Values
from pushstream.transformer import Probe, Flatten, Take
from pushstream.consumer import Collect

p = push(Values([(i for i in range(3)), (i for i in range(3,6))]),
         Probe('1'),
         Flatten(),
         Probe('2'),
         Take(4),
         Probe('3'),
         Collect(close=print))
