#Write your monitoring code here 
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum as spark_sum, count, current_timestamp
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression

def main():
    spark = SparkSession.builder \
        .appName("DriftMonitoring") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 1. Schéma et entraînement initial (comme en Phase 1)
    feature_cols = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount"]
    schema = StructType([StructField(f, DoubleType(), True) for f in feature_cols])

    print(">>> 🧠 Entraînement du modèle de référence (Baseline)...")
    static_df = spark.read.csv("/app/data/creditcard.csv", header=True, inferSchema=True)
    sample_df = static_df.sample(withReplacement=False, fraction=0.01, seed=42)
    
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
    lr = LogisticRegression(featuresCol="features", labelCol="Class", maxIter=10)
    
    pipeline_data = assembler.transform(sample_df)
    model = lr.fit(pipeline_data)
    print(">>> ✅ Modèle prêt. Passage en mode Monitoring.")

    # 2. Lecture du flux Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .load()

    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # 3. Prédictions
    stream_features = assembler.transform(parsed_stream)
    predictions = model.transform(stream_features)

    # 4. 📈 MONITORING : Calcul des métriques sur des fenêtres de temps
    # On ajoute l'heure de traitement actuelle pour créer nos fenêtres
    preds_with_time = predictions.withColumn("processing_time", current_timestamp())

    # On groupe par fenêtres de 15 secondes pour surveiller l'évolution
    drift_monitor = preds_with_time \
        .withWatermark("processing_time", "1 minute") \
        .groupBy(window(col("processing_time"), "15 seconds")) \
        .agg(
            count("*").alias("total_transactions"),
            avg("Amount").alias("avg_amount"),
            spark_sum("prediction").alias("predicted_frauds")
        ) \
        .withColumn("fraud_rate_percentage", (col("predicted_frauds") / col("total_transactions")) * 100)

    # 5. Affichage du Dashboard en temps réel
    print(">>> 📊 Démarrage du tableau de bord de Drift Monitoring...")
    query = drift_monitor.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()