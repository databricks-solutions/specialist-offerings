"""Kafka (Event Hubs) publisher used by the ForEachBatch sink. Waits for broker acks and records the delivery time
of every message, so published_at in the outbox is when the broker confirmed it."""
from datetime import datetime, timezone

from confluent_kafka import Producer


class Publisher:
    def __init__(self, bootstrap: str, connection_string: str, compression: str = "none"):
        self.p = Producer({"bootstrap.servers": bootstrap, "security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
                           "sasl.username": "$ConnectionString", "sasl.password": connection_string,
                           "acks": "all", "linger.ms": 0, "message.max.bytes": 1_000_000,
                           # Event Hubs: keepalive and metadata refresh under its 240 s idle close; request timeout
                           # must exceed 20 s (Microsoft's librdkafka guidance)
                           "socket.keepalive.enable": True, "metadata.max.age.ms": 180000, "request.timeout.ms": 30000,
                           "compression.type": compression})

    def publish(self, topic: str, items: list[tuple[str, str]], timeout_s: float = 15.0) -> list[datetime]:
        """items: [(key, value)]. Returns delivery times in order; raises if any message failed."""
        if not items:
            return []
        done: dict[int, datetime] = {}
        errors: list = []

        def cb(i):
            def _cb(err, _msg):
                if err:
                    errors.append(err)
                else:
                    done[i] = datetime.now(timezone.utc)
            return _cb

        for i, (k, v) in enumerate(items):
            while True:
                try:
                    self.p.produce(topic, key=k, value=v, on_delivery=cb(i))
                    break
                except BufferError:
                    self.p.poll(0.05)
            self.p.poll(0)
        remaining = self.p.flush(timeout_s)
        if errors or remaining or len(done) != len(items):
            raise RuntimeError(f"publish to {topic} failed: errors={errors[:3]} undelivered={remaining}")
        return [done[i] for i in range(len(items))]
