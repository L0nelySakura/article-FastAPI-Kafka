"""Фильтр access-лога: health-проверки не должны топить полезные записи.

Оба сервиса держат по своей копии фильтра (общего пакета у них нет),
поэтому каждый тест прогоняется по обеим.
"""
import logging

import pytest

from indexer.app.logging_config import HealthCheckAccessFilter as IndexerFilter
from publisher.app.logging_config import HealthCheckAccessFilter as PublisherFilter

pytestmark = pytest.mark.parametrize(
    "filter_cls", [PublisherFilter, IndexerFilter], ids=["publisher", "indexer"]
)


def _access_record(path: str, status: int, method: str = "GET") -> logging.LogRecord:
    """Запись в том виде, в каком её делает uvicorn.access."""
    return logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg='%s - "%s %s HTTP/%s" %d',
        args=("127.0.0.1:54321", method, path, "1.1", status),
        exc_info=None,
    )


def test_successful_health_check_is_dropped(filter_cls):
    assert filter_cls().filter(_access_record("/health", 200)) is False


def test_failing_health_check_is_kept(filter_cls):
    """503 на /health — ровно то, что нужно увидеть в логе."""
    assert filter_cls().filter(_access_record("/health", 503)) is True


def test_business_requests_are_kept(filter_cls):
    assert filter_cls().filter(_access_record("/articles/", 201, method="POST")) is True
    assert filter_cls().filter(_access_record("/search?q=kafka", 200)) is True


def test_unexpected_record_shape_is_kept(filter_cls):
    """Молча терять строку хуже, чем оставить лишнюю."""
    record = logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="что-то своё",
        args=None,
        exc_info=None,
    )
    assert filter_cls().filter(record) is True
    assert filter_cls().filter(_access_record("/health", "не-число")) is True  # type: ignore[arg-type]


def test_application_logs_are_untouched(filter_cls):
    """Фильтр висит на uvicorn.access, но не должен реагировать на записи
    приложения, если вдруг окажется прикреплён шире."""
    record = logging.LogRecord(
        name="app.service",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="article created id=%s version=%s",
        args=("abc", 1),
        exc_info=None,
    )
    assert filter_cls().filter(record) is True
