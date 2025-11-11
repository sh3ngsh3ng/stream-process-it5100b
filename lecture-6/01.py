import bytewax.operators as op
from bytewax.testing import TestingSource
from bytewax.dataflow import Dataflow

flow = Dataflow('example')
dataset = [0,1,2,3,4,5]
start = op.input('input', flow, TestingSource(dataset))
mapped = op.map('mapped', start, lambda x: x + 1)
filtered_node = op.filter('filtered-stream', mapped, lambda x: x % 2 == 0)
op.inspect('show_mapped', filtered_node)

# python -m bytewax.run 01:flow