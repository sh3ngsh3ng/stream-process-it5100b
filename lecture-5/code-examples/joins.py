from bytewax.dataflow import Dataflow
import bytewax.operators as op
from bytewax.testing import TestingSource

flow = Dataflow('join_example')

names_data = [
    { 'id': 'abc', 'username': 'Alice' },
    { 'id': 'bcd', 'username': 'Bob' },
    { 'id': 'bcd', 'username': 'Bobby' },
    { 'id': 'cde', 'username': 'Charlie' }
]

email_data = [
    { 'id': 'cde', 'email': 'charlie@u.nus.edu' },
    { 'id': 'abc', 'email': 'alice@u.nus.edu' },
    { 'id': 'cde', 'email': 'charlie2@u.nus.edu' }
]

names = op.input('names', flow, TestingSource(names_data))
keyed_names = op.key_on('keyed_names', names, lambda x: x['id'])

emails = op.input('emails', flow, TestingSource(email_data))
keyed_emails = op.key_on('keyed_emails', emails, lambda x: x['id'])

combined = op.join('joined', keyed_names, keyed_emails, emit_mode='running')

def as_full_user(pair):
    if not pair[0] or not pair[1]:
        return None
    return { 'id': pair[0]['id'], 'username': pair[0]['username'], 'email': pair[1]['email']}

full_users = op.filter_map_value('joined_mapped', combined, as_full_user)

op.inspect('check_joined', full_users)

