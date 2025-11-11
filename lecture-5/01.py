import bytewax.operators as op
from bytewax.testing import TestingSource
from bytewax.dataflow import Dataflow

flow = Dataflow('example')
dataset = [0,1,2,3,4,5]

start = op.input('input', flow, TestingSource(dataset))
mapped = op.map('mapped', start, lambda x: x + 1)

op.inspect('show_mapped', mapped)

