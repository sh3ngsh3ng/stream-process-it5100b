import reactivex as rx
import reactivex.operators as op

rx.timer(1,1).subscribe(print)

input() # artificially wait until program has completed