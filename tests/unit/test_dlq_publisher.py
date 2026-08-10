"""DLQPublisher: как именно необрабатываемое сообщение попадает в DLQ.

Подменён только aiokafka-продюсер, поэтому формирование заголовков и
сохранение payload проверяются боевым кодом.
"""
import pytest

from indexer.app.dlq import DLQPublisher
from tests.unit.conftest import FakeDLQProducer, kafka_record


@pytest.fixture
async def dlq():
    # Фикстура асинхронная не случайно: AIOKafkaProducer захватывает
    # событийный цикл прямо в конструкторе, так что вне работающего loop
    # DLQPublisher не собрать.
    publisher = DLQPublisher(bootstrap_servers="unused:9092", topic="article.published.dlq")
    publisher._producer = FakeDLQProducer()
    return publisher


async def test_sends_to_configured_topic(dlq):
    await dlq.send(kafka_record(b"{broken"), reason="malformed payload")
    assert dlq._producer.sent[0].topic == "article.published.dlq"


async def test_payload_is_preserved_byte_for_byte(dlq):
    """Нормализовать payload нельзя — иначе сообщение нечем переиграть."""
    garbage = b'{"broken": \xff\xfe not even utf-8'
    await dlq.send(kafka_record(garbage), reason="malformed payload")
    assert dlq._producer.sent[0].value == garbage


async def test_key_is_preserved(dlq):
    await dlq.send(kafka_record(b"{broken", key=b"article-key"), reason="whatever")
    assert dlq._producer.sent[0].key == b"article-key"


async def test_headers_carry_origin_coordinates(dlq):
    await dlq.send(kafka_record(b"{broken", offset=42), reason="malformed payload")

    headers = dict(dlq._producer.sent[0].headers)
    assert headers["x-original-topic"] == b"article.published"
    assert headers["x-original-partition"] == b"0"
    assert headers["x-original-offset"] == b"42"


async def test_headers_carry_reason(dlq):
    await dlq.send(kafka_record(b"{broken"), reason="payload does not match article.published")
    headers = dict(dlq._producer.sent[0].headers)
    assert headers["x-error-reason"] == b"payload does not match article.published"


async def test_non_ascii_reason_survives(dlq):
    await dlq.send(kafka_record(b"{broken"), reason="битый payload")
    headers = dict(dlq._producer.sent[0].headers)
    assert headers["x-error-reason"].decode("utf-8") == "битый payload"
