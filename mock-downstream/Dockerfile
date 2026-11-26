FROM python:3.12.9-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MOCK_DOWNSTREAM_HOST=0.0.0.0 \
    MOCK_DOWNSTREAM_PORT=8105

WORKDIR /app

RUN useradd --create-home --uid 10001 appuser

COPY tests/mock_downstream.py /app/mock_downstream.py
RUN chown -R appuser:appuser /app

USER appuser

EXPOSE 8105

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python -c "import urllib.request; r = urllib.request.urlopen('http://127.0.0.1:8105/health', timeout=2); assert r.status == 200"

CMD ["python", "-u", "/app/mock_downstream.py"]
