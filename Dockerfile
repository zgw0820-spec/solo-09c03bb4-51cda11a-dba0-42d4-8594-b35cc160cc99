FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data \
    LOCK_DB_PATH=/data/locks.db \
    SAMPLE_FILE=/data/sample.bin

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# Single worker: the in-process write mutex plus SQLite WAL gives strict
# serializable lock decisions; scaling to multiple workers would require
# moving the mutex into the database (BEGIN IMMEDIATE already covers this).
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
