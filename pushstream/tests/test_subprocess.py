from pushstream.errors import PushError
from pushstream import push
from pushstream.pipeline import Pipeline
from pushstream.consumer import Collect, Count
from pushstream.consumer import Subprocess as SubprocessC
from pushstream.producer import Values
from pushstream.producer import Subprocess as SubprocessP
from pushstream.transformer import Subprocess, Splitlines, Map, Probe

push(Values([]),
     #Probe('1'),
     Subprocess(['cat', 'output.txt']),
     Splitlines(),
     Map(lambda s : s + b'\n'),
     #Probe('2'),
     Subprocess(['grep', 'foo']),
     #Probe('3'),
     Splitlines(),
     Collect(close=print))

