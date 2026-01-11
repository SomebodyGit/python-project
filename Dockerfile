FROM python:3.13

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    gcc \
    libsqlite3-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

RUN mkdir -p /app/data /app/logs && \
    chmod -R 755 /app/data /app/logs

COPY src/ ./src/

EXPOSE 8000

CMD ["python", "src/bot.py"]