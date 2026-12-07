from pushstream import push
from pushstream.producer import Values
from pushstream.transformer import Probe
from pushstream.consumer import Collect

p = push(Values(i for i in range(3)),
         Probe('1'),
         Collect(close=print))
