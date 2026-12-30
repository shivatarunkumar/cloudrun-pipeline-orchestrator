# Build from the repo root: docker build -f staging-job/Dockerfile .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY staging-job/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY shared ./shared
COPY orchestrator-service/config ./config
COPY staging-job/main.py ./
COPY staging-job/sql ./sql
USER nobody
CMD ["python", "main.py"]
