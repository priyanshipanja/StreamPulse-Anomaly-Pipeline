FROM python:3.13-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STREAMPULSE_HOST=0.0.0.0 \
    STREAMPULSE_HTTP_PORT=8095 \
    STREAMPULSE_WS_PORT=8096

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY web/ ./web/

EXPOSE 8095 8096

CMD ["python", "-m", "src.app"]
