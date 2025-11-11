from   bytewax                       import operators as op
from   bytewax.connectors.kafka      import KafkaSinkMessage, KafkaSourceMessage, operators as kop
from   bytewax.dataflow              import Dataflow
import bytewax.operators.windowing as win
from   bytewax.operators.windowing   import EventClock, TumblingWindower
from   confluent_kafka.serialization import Deserializer, StringDeserializer, StringSerializer, Serializer

from   datetime  import datetime, timezone, timedelta
from   demoutils import Temperature
import json
from   typing    import Any

class TemperatureDeserializer(Deserializer):
    def __call__(self, value, ctx = None):
        if value is None:
            return None
        return Temperature.deserialize(value)

class MyIntDeserializer(Deserializer):
    def __call__(self, value, ctx = None):
        if value is None:
            return None
        return int.from_bytes(value, 'big')

class MyJsonSerializer(Serializer):
    def __call__(self, value, ctx = None):
        if value is None:
            return None
        return json.dumps(value).encode()

brokers = ['localhost:9092', 'localhost:9093', 'localhost:9094']

flow = Dataflow('example')

temp_topics = ['temperatures']
wind_topics = ['wind']
out_topic = 'report'


key_de = StringDeserializer()
val_de = TemperatureDeserializer()

start_time = datetime(2025, 1, 1, tzinfo=timezone.utc)
clock = EventClock(lambda e: datetime.fromtimestamp(e.timestamp[1] // 1000, tz=timezone.utc), 
                   wait_for_system_duration=timedelta(seconds=10))
windower = TumblingWindower(length=timedelta(seconds=10), 
                            align_to=start_time)

temp_inp = kop.input('kafka-temps', flow, brokers=brokers, topics=temp_topics)
temp_stream = kop.deserialize('kafka-temps-deserialized', temp_inp.oks, key_deserializer=key_de, val_deserializer=val_de)
keyed_temps = op.key_on('keyed_temps', temp_stream.oks, lambda x: x.key)
win_temps = win.collect_window('windowed_temps', keyed_temps, clock, windower)
def get_avg_temp(window: tuple[int, list[KafkaSourceMessage]]):
    _, values = window
    total = 0
    t = None
    for i in values:
        total += i.value.as_celsius().amount
        t = i.timestamp
    return Temperature.celsius(total / len(values)), t
avg_temps = op.map_value('avg_temps', win_temps.down, get_avg_temp)



wind_inp = kop.input('kafka-wind', flow, brokers=brokers, topics=wind_topics)
wind_stream = kop.deserialize('kafka-wind-deserialized', wind_inp.oks, key_deserializer=key_de, val_deserializer=MyIntDeserializer())
keyed_wind = op.key_on('keyed_wind', wind_stream.oks, lambda x: x.key)
win_wind = win.collect_window('windowed_wind', keyed_wind, clock, windower)
def get_avg_wind(window):
    _, values = window
    total = 0
    t = None
    for i in values:
        total += i.value
        t = i.timestamp
    return total / len(values), t
avg_wind = op.map_value('avg_wind', win_wind.down, get_avg_wind)

joined_temp_wind = op.join('joined_temp_wind', avg_temps, avg_wind, emit_mode='running')

def process_join(pair):
    left, right = pair
    if left is None or right is None:
        return None
    if left[1] < right[1]:
        return { 'temp': left[0], 'wind': right[0], 'timestamp': right[1] }
    return { 'temp': left[0], 'wind': right[0], 'timestamp': left[1] }

processed_temp_wind = op.filter_map_value('processed_temp_wind', joined_temp_wind, process_join)

def as_sink_message(pair: tuple[str, dict[str, Any]]):
    k, d = pair
    t = d['timestamp'][1]
    d = { 'temp': int(d['temp'].as_celsius().amount * 100) + 27315,
          'wind': int(d['wind'] * 100) }
    return KafkaSinkMessage(key=k, value=d, timestamp=t)

out_stream = op.map('out_stream', processed_temp_wind, as_sink_message)

op.inspect('final', out_stream)

serialized = kop.serialize('out_serialized', out_stream, key_serializer=StringSerializer(), val_serializer=MyJsonSerializer())

kop.output('kafka-out', serialized, brokers=brokers, topic=out_topic)

