from demoutils import Temperature, now, to_datetime
from kafka import KafkaProducer
import time
from random import randint
import logging
logging.basicConfig(level=logging.DEBUG)

TEMP_TOPIC = 'temperatures'
WIND_TOPIC = 'wind'
temp_config = {
    # bootstrap_servers is a list of host:port's for the producer to bootstrap a connection
    # to the kafka cluster
    'bootstrap_servers': ['localhost:9092', 'localhost:9093', 'localhost:9094'],
    # a client ID
    'client_id': 'MyProducer',
    # function to serialize keys into bytes
    'key_serializer': lambda s: s.encode(),
    # function to serialize values into bytes
    'value_serializer': Temperature.serialize,
    # acknowledgement: all has the strongest guarantee, i.e. leaders + followers
    # must acknowledge receipt
    'acks': 'all'
}
temp_producer = KafkaProducer(**temp_config)

wind_config = temp_config.copy()
wind_config['value_serializer'] = lambda s: s.to_bytes((s.bit_length() + 7) // 8, 'big')
wind_producer = KafkaProducer(**wind_config)


def done_callback(record_metadata):
    logging.debug(f'sent\n\ttopic: {record_metadata.topic}\n\tpartition: {record_metadata.partition}\n\toffset: {record_metadata.offset}')

locs = {
    'New York': (-8, 13),
    'London': (3, 9),
    'Singapore': (23, 34),
    'Beijing': (-11, 6),
    'Shanghai': (0, 10),
    'Mumbai': (23, 33),
    'Delhi': (9, 23),
    'Tokyo': (-2, 10),
    'Seoul': (-14, 6),
    'Istanbul': (5, 12),
    'São Paulo': (20, 30),
    'Moscow': (-7, 1),
    'Melbourne': (18, 34)
}


try:
    while True:
        for country, (low, hi) in locs.items():
            n = now()
            temp = Temperature.random(min=low, max=hi)
            t = n + randint(-5000, 5000)
            logging.debug(f'sending message\n\ttopic: {TEMP_TOPIC}\n\tkey: {country}\n\tvalue:{temp}\n\ttimestamp: {to_datetime(t).strftime("%d %b %Y %I:%M:%S %p")}')
            temp_producer.send(TEMP_TOPIC, key=country, value=temp, timestamp_ms=t).add_callback(done_callback)
            wind = randint(0, 10)
            logging.debug(f'sending message\n\ttopic: {WIND_TOPIC}\n\tkey: {country}\n\tvalue:{wind}\n\ttimestamp: {to_datetime(t).strftime("%d %b %Y %I:%M:%S %p")}')
            wind_producer.send(WIND_TOPIC, key=country, value=wind, timestamp_ms=t).add_callback(done_callback)

        time.sleep(1)
except KeyboardInterrupt:
    temp_producer.close()
    wind_producer.close()

