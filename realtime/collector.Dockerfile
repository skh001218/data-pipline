FROM python:3.13.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.10.1 msgpack==1.1.1
WORKDIR /app
COPY collector_ack.py ./
USER 65534:65534
CMD ["python", "-B", "collector_ack.py"]
