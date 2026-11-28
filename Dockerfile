ARG PYTHON_VERSION=3.11
FROM python:${PYTHON_VERSION}-slim

ARG PIP_INDEX_URL=https://pypi.org/simple
ARG PIP_TIMEOUT=60

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY migrations ./migrations

RUN pip install --no-cache-dir --timeout ${PIP_TIMEOUT} --index-url ${PIP_INDEX_URL} .

EXPOSE 8000

CMD ["harness", "serve", "--host", "0.0.0.0", "--port", "8000"]
