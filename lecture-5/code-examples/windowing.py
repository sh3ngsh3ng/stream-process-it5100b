from datetime import timedelta, timezone, datetime
import bytewax.operators as op
import bytewax.operators.windowing as win
from bytewax.operators.windowing import EventClock, TumblingWindower
from bytewax.testing import TestingSource
from bytewax.dataflow import Dataflow

dataset = [1, 0, 5, 3, 2, 6, 4, 7]
start_time = datetime(2025, 2, 1, tzinfo=timezone.utc)

flow = Dataflow("windowing_example")
inn = op.input("input", flow, TestingSource(dataset))
keyed = op.key_on("keyed stream", inn, lambda _: "constant_key")

clock = EventClock(
    lambda e: start_time + timedelta(seconds=e),
    wait_for_system_duration=timedelta(seconds=2),
)
windower = TumblingWindower(length=timedelta(seconds=2), align_to=start_time)

win_out = win.collect_window("windowed", keyed, clock, windower)

op.inspect("window metadata", win_out.down)
