# One image runs every node; docker-compose.yml sets NODE_ID and PEERS.
FROM python:3.14-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 DATA_DIR=/data

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY kvstore ./kvstore
COPY client/client.py ./client/client.py

# Run as a normal user that owns the data folder
RUN useradd --no-create-home kv && mkdir /data && chown kv /data
USER kv

EXPOSE 8001
CMD ["python", "-m", "uvicorn", "kvstore.server:app", "--host", "0.0.0.0", "--port", "8001", "--log-level", "warning"]
