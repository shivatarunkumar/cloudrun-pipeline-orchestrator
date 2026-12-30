# Build from the repo root: docker build -f raw-job/Dockerfile .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY raw-job/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY shared ./shared
COPY orchestrator-service/config ./config
COPY raw-job/main.py ./
USER nobody
CMD ["python", "main.py"]
