FROM python:3.9-slim-bookworm

# Installation de Java 17 (pour Spark)
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps && \
    apt-get clean;

# Installation des dépendances (PySpark, Kafka, et Scikit-learn pour le ML)
RUN pip install pyspark==3.5.0 kafka-python pandas scikit-learn

WORKDIR /app
CMD ["tail", "-f", "/dev/null"]