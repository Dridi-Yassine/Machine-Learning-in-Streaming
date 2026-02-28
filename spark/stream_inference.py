#Write your schema inference code here
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression

def main():
    spark = SparkSession.builder \
        .appName("StreamingMLInference") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 1. Définition du Schéma (Dataset Kaggle : Time, V1 à V28, Amount)
    feature_cols = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount"]
    schema = StructType([StructField(f, DoubleType(), True) for f in feature_cols])

    # 2. Entraînement "à la volée" d'un modèle pour simuler le "pre-trained model"
    print(">>> Entraînement du modèle initial sur un échantillon statique...")
    static_df = spark.read.csv("/app/data/creditcard.csv", header=True, inferSchema=True)
    
    # On prend seulement 1% des données pour que l'entraînement dure 5 secondes
    sample_df = static_df.sample(withReplacement=False, fraction=0.01, seed=42)
    
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
    lr = LogisticRegression(featuresCol="features", labelCol="Class", maxIter=10)
    
    # Préparation et Fit
    pipeline_data = assembler.transform(sample_df)
    model = lr.fit(pipeline_data)
    print(">>>  Modèle prêt pour l'inférence en temps réel !")

    # 3. Connexion à Kafka (Streaming)
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .load()

    # 4. Parsing du JSON
    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # 5. Inférence (Application du modèle sur le flux)
    stream_features = assembler.transform(parsed_stream)
    predictions = model.transform(stream_features)

    # On sélectionne les colonnes intéressantes : 
    # Le montant, la prédiction (0 = Normal, 1 = Fraude), et la probabilité
    results = predictions.select("Time", "Amount", "prediction", "probability")

    # 6. Affichage des résultats en temps réel
    print(">>> 🚀 Démarrage de l'inférence sur le flux Kafka...")
    query = results.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()