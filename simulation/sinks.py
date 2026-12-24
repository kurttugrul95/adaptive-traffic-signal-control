"""Olcum mesajlarinin yazildigi yerler: dosya (Kafka olmadan test) veya Kafka."""
import json
import os


def encode(message):
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


class FileSink:
    def __init__(self, path):
        self._handle = open(path, "wb")

    def send(self, key, message):
        self._handle.write(encode(message) + b"\n")

    def close(self):
        self._handle.close()


class MultiSink:
    """Ayni mesaji birden fazla yere yazar (Kafka + yerel kopya)."""

    def __init__(self, *sinks):
        self._sinks = sinks

    def send(self, key, message):
        for sink in self._sinks:
            sink.send(key, message)

    def close(self):
        for sink in self._sinks:
            sink.close()


class KafkaSink:
    def __init__(self, config, topic_key="topic_measurements"):
        from kafka import KafkaProducer

        servers = os.environ.get("KAFKA_BOOTSTRAP", config["kafka"]["bootstrap_servers"])
        self._topic = config["kafka"][topic_key]
        self._producer = KafkaProducer(bootstrap_servers=servers, linger_ms=20)
        self._error = None

    def send(self, key, message):
        if self._error:
            raise self._error
        future = self._producer.send(self._topic, key=key.encode("utf-8"), value=encode(message))
        future.add_errback(self._remember)

    def _remember(self, error):
        self._error = error

    def close(self):
        self._producer.flush()
        self._producer.close()
        if self._error:
            raise self._error
