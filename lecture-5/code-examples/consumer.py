from kafka import KafkaConsumer
from demoutils import to_datetime, Temperature

import json

config = {
    # bootstrap_servers is a list of host:port's for the producer to bootstrap a connection
    # to the kafka cluster
    "bootstrap_servers": ["localhost:9092", "localhost:9093", "localhost:9094"],
    # a client ID
    "client_id": "MySimpleConsumer1",
    # group ID this client belongs to
    "group_id": "MySimpleConsumerGroup1",
    # function to deserialize keys from bytes
    "key_deserializer": lambda s: s.decode(),
    # function to deserialize values from bytes
    "value_deserializer": json.loads,
    # we do not want to autocommit offsets so that we can replay
    # the application; usually we set this to True so that
    # this consumer can resume where it left off in case of
    # failure
    "enable_auto_commit": False,
    # paired with the previous setting, when we start a new connection,
    # kafka has not registered any offsets for this consumer [group].
    # by default, Kafka will begin this consumer with the latest offset
    # by changing this to earliest, we will always replay all the
    # messages from the beginning
    "auto_offset_reset": "earliest",
}


consumer = KafkaConsumer("report", **config)

try:
    for message in consumer:
        message.value["temp"] = Temperature.celsius(
            (message.value["temp"] - 27315) / 100
        )
        print(
            f'received:\n\tTopic: {message.topic}\n\tPartition: {message.partition}\n\tOffset: {message.offset}\n\tKey: {message.key}\n\tValue: {message.value}\n\tTimestamp: {to_datetime(message.timestamp).strftime("%d %b %Y %I:%M:%S %p")}'
        )
except KeyboardInterrupt:
    consumer.close()
