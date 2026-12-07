# Development 

From within this `src` directory, install the module to track changes in this repo:

```
    pip install --editable .
```

From within the `pushstream/tests/` directory, run ```python test_seq_count.py```.
You should see the following output:
```
probe(1).resume(): sink.paused==False source.ended==False source.pending==False
probe(1).write(0)
probe(1).write(0) return: sink.paused==False source.pending==False
probe(1).write(1)
probe(1).write(1) return: sink.paused==False source.pending==False
probe(1).close() sink.closed==False
probe(1).abort() source.ended==True
probe(1).resume() return: source.ended==True source.pending==False
2
```
