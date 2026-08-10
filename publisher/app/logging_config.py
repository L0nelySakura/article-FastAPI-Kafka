import logging

_HEALTH_PATH = "/health"


class HealthCheckAccessFilter(logging.Filter):

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            args = record.args
            if not isinstance(args, tuple) or len(args) < 5:
                return True
            path, status = str(args[2]), int(args[4])
        except (TypeError, ValueError, IndexError):
            return True
        return not (path.startswith(_HEALTH_PATH) and 200 <= status < 400)


def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level)
    logging.getLogger("uvicorn.access").addFilter(HealthCheckAccessFilter())
