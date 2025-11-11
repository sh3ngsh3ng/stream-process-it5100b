from a1utils import *
import stream as stream

import reactivex
from reactivex import operators as ops
from reactivex import Observable
import time
"""
Question 1
Complete the happy_sum function.
"""

def happy_sum(n):
    return stream.reduce(lambda acc, x: acc + x ** 2, -1)(
        stream.concat_left(list(range(1, n + 1)))(list(range(1, n + 1)))
    )

# print(happy_sum(1))
# print(happy_sum(5))
# print(happy_sum(10))

"""
Question 2
Complete the moving_average function. See the sample_temperatures stream in a1utils.py for a test case.
"""


def moving_average(s, n):
    return stream.pipe(
        stream.window(n),
        stream.map(lambda window: sum(t.amount for t in window) / n),
        stream.map(Temperature.celsius)
    )(s)

# temps = stream.map(Temperature.celsius)(stream.of([1,2,3,4,5]))
# stream.foreach(print)(moving_average(temps, 3))

"""
Question 3
Complete the unfulfilled_orders function.
"""

def unfulfilled_orders(s):
    def update_inventory(inventory, order):
        food, qty = order
        inv = inventory.copy()
        current = inv.get(food, 0)
        if qty >= 0:
            inv[food] = current + qty
            return inv, None
        else:
            if current + qty >= 0:
                inv[food] = current + qty
                return inv, None
            else:
                inv[food] = 0
                return inv, (food, abs(current + qty))

    return stream.pipe(
        stream.scan(lambda acc, order: update_inventory(acc[0], order), ({}, None)),
        stream.map(lambda pair: pair[1]),
        stream.filter(lambda x: x is not None)
    )(s)

sample_orders = stream.of([('bread', 5), ('eggs', 3), ('bread', -2), ('eggs', -2),
 ('eggs', -3), ('bread', 1), ('bread', -5)])
stream.foreach(print)(unfulfilled_orders(sample_orders))
"""
Question 4
Complete the merge_readings function. See the sample_sensor_readings dictionary in a2utils.py for a test case.
"""


def merge_readings(d):
    # pair[1] is an observable
    streams = map(
        lambda pair: pair[1].pipe(ops.map(lambda t: (pair[0], t))),
        d.items() # (id, list(Observables))
    )

    # streams gives [Observable('abc'), Observable('bcd')]
    # * -> reactivex.merge(Observable('abc'), Observable('bcd'))
    # merge -> just merges the two observables
    return reactivex.merge(*streams)

# _ = merge_readings(sample_sensor_readings).subscribe(print)
# input()

"""
Question 5
Complete the process_orders function. See the `sample_orders` observable in a2utils.py for a test case.
"""

# o = Order('123', [Food('watermelon'), Food('pear')])
# print(o.food_items[0].prepare()) # observable

def process_orders(s):
    return s.pipe(
        ops.flat_map( # flat_map here is because using map will result in Observable[Observable(CompletedOrder)]
            lambda order: reactivex.zip(*(food.prepare() for food in order.food_items)).pipe(
                ops.map(lambda prepared: order.complete(prepared))
            )
        )
    )

# _ = process_orders(sample_food_orders).subscribe(lambda x: print(f'completed {x}'))
# input()

"""
Question 6
Complete the fraudulent_transactions function. See the `sample_transactions` observable in a2utils.py for a test case.
"""


def fraudulent_transactions(s):
    return s.pipe(
        ops.group_by(lambda transaction: transaction.user_id),
        ops.flat_map(lambda group: 
                        group.pipe(
                            ops.pairwise(),
                            # if >= 5000 times previous transaction
                            ops.filter(lambda pair: pair[1].amount / pair[0].amount >= 5000),
                            ops.map(lambda pair: pair[1])
                        )
                     )
    )

# _ = fraudulent_transactions(sample_transactions).subscribe(print)
# input()

