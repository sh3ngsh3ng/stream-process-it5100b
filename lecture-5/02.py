
# Stateful operations
def update(old_state, value):
    if state is None:
        state = 0
    new_balance = state + value[1]
    return new_balance, (value[0], new_balance)

# latest_balance = op.stateful_map('update_balance', ls, update)