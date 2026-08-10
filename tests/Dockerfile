FROM python:3.11-slim

WORKDIR /app

COPY tests/requirements.txt ./tests/requirements.txt
RUN pip install --no-cache-dir -r tests/requirements.txt

COPY pytest.ini .
COPY tests ./tests

# Код сервисов сюда намеренно не копируется: интеграционный набор работает
# с контуром как с чёрным ящиком, через HTTP и Kafka.
CMD ["pytest", "tests/integration", "-v"]
