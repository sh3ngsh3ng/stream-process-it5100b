import reactivex

my_timed_observable = reactivex.timer(1,1)

import reactivex.operators
import reactivex.operators as op

my_buffered_observable = my_timed_observable.pipe(op.buffer_with_count(3,1))
_ = my_buffered_observable.subscribe(print)


my_windowed_observable = my_timed_observable.pipe(op.window_with_count(3,1))
_ = my_windowed_observable.subscribe(print) # prints observables

_ = my_windowed_observable.subscribe(lambda chunk: chunk.subscribe(print))
