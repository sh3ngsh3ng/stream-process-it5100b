import bytewax.operators as op
from bytewax.testing import TestingSource
from bytewax.dataflow import Dataflow

dataset = [
    ('abc', 1000),
    ('bcd', 900),
    ('abc', -100),
    ('bcd', -500),
    ('abc', -600),
    ('bcd', -300)
]

flow = Dataflow('state_example')
inn = op.input('input', flow, TestingSource(dataset))
keyed = op.key_on('keyed stream', inn, lambda x: x[0])

def update(state, value):
    if state is None:
        state = 0
    new_balance = state + value[1]
    return new_balance, (value[0], new_balance)

latest_balance = op.stateful_map('update_balance', keyed, update)

op.inspect('txn', inn)
op.inspect('updated_balances', latest_balance)

