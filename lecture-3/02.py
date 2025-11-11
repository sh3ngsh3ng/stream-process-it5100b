import reactivex as rx
import reactivex.operators as op

rx.timer(1, 1).pipe(
    op.map(lambda x: x + 1),
    op.filter(lambda x: x % 2 == 0)
).subscribe(print)

input()