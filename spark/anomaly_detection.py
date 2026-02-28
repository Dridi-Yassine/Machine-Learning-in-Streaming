#Write your anomaly detection code here
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, mean, stddev
from pyspark.sql.types import StructType, StructField, DoubleType

def process_batch(batch_df, batch_id):
    """
    Cette fonction est exécutée sur chaque micro-batch de données reçu.
    Elle calcule les stats en temps réel et isole les anomalies.
    """
    # S'il y a moins de 2 lignes, on ne peut pas calculer d'écart-type
    if batch_df.count() < 2:
        return
        
    # 1. Calcul des statistiques simples sur le flux courant
    stats = batch_df.select(
        mean(col("Amount")).alias("mean_amt"),
        stddev(col("Amount")).alias("stddev_amt")
    ).collect()[0]
    
    mean_amt = stats["mean_amt"]
    stddev_amt = stats["stddev_amt"]
    
    # Sécurité : si l'écart-type est nul ou inexistant, on passe
    if stddev_amt is None or stddev_amt == 0:
        return
        
    print(f"\n---  Micro-Batch {batch_id} | Moyenne: {mean_amt:.2f}$ | Écart-type: {stddev_amt:.2f}$ ---")
    
    # 2. Définition du comportement "Normal" (Règle des 3 sigmas)
    # Tout ce qui dépasse (Moyenne + 3 * Ecart-Type) est considéré comme une anomalie
    threshold = mean_amt + (3 * stddev_amt)
    
    # 3. Filtrage des événements qui dévient significativement
    anomalies = batch_df.filter(col("Amount") > threshold)
    
    # 4. Affichage des alertes
    anomalies_count = anomalies.count()
    if anomalies_count > 0:
        print(f"⚠️ {anomalies_count} ANOMALIE(S) DÉTECTÉE(S) (Montant > {threshold:.2f}$) :")
        # On affiche le temps et le montant des transactions frauduleuses suspectées
        anomalies.select("Time", "Amount").show(truncate=False)
    else:
        print("✅ Comportement normal. Aucune déviation majeure détectée.")

def main():
    spark = SparkSession.builder \
        .appName("AnomalyDetectionStreaming") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # Définition du schéma Kaggle
    feature_cols = ["Time"] + [f"V{i}" for i in range(1, 29)] + ["Amount"]
    schema = StructType([StructField(f, DoubleType(), True) for f in feature_cols])

    # Lecture depuis Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .load()

    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # Lancement du flux avec notre fonction de détection
    print(">>> 🕵️ Démarrage du radar de détection d'anomalies (Z-score)...")
    query = parsed_stream.writeStream \
        .foreachBatch(process_batch) \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()