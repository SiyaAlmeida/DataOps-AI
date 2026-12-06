FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/dataops

WORKDIR /opt/dataops

COPY requirements-streaming.txt /tmp/requirements-streaming.txt
RUN pip install --no-cache-dir -r /tmp/requirements-streaming.txt \
    && useradd --create-home --uid 10001 dataops

COPY . /opt/dataops
USER dataops

CMD ["python", "-m", "streaming.run_consumer"]
