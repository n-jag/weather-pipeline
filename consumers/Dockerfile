FROM bitnami/spark:3.4.0

USER root

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "spark_consumer.py"]
