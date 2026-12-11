FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.115.12 uvicorn==0.34.2 pymongo==4.12.1 confluent-kafka==2.10.0
COPY app/ /app/
COPY index.html /index.html
USER 65534:65534
CMD ["uvicorn", "api.api:app", "--host", "0.0.0.0", "--port", "8000"]
