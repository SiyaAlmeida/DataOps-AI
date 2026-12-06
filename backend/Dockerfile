FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/dataops

WORKDIR /opt/dataops

COPY backend/requirements.txt /tmp/backend-requirements.txt
COPY requirements-streaming.txt /tmp/streaming-requirements.txt
RUN pip install --no-cache-dir \
        -r /tmp/backend-requirements.txt \
        -r /tmp/streaming-requirements.txt \
    && useradd --create-home --uid 10001 dataops

COPY --chown=dataops:dataops . /opt/dataops

USER dataops
EXPOSE 8000

CMD ["uvicorn", "backend.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
