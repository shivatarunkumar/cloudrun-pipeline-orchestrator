# Build from the repo root: docker build -f curation-job/Dockerfile .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY curation-job/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY shared ./shared
COPY orchestrator-service/config ./config
COPY curation-job/main.py ./
COPY curation-job/sql ./sql
USER nobody
CMD ["python", "main.py"]
