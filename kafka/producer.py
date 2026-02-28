#Write your kafka producer code here
import csv
import json
import time
import os
from kafka import KafkaProducer

def main():
    producer = KafkaProducer(
        bootstrap_servers='kafka:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    topic = "transactions"
    
    file_path = "/app/data/creditcard.csv" 

    print(f">>> Streaming des transactions depuis {file_path} vers '{topic}'...")

    if not os.path.exists(file_path):
        print(f"❌ Erreur : Fichier introuvable ({file_path}).")
        print("Veuillez télécharger le dataset depuis Kaggle et le placer dans le dossier 'data/'.")
        return

    try:
        with open(file_path, 'r') as file:
            reader = csv.DictReader(file)
            for row in reader:
                # Conversion des valeurs en float (le dataset ne contient que des nombres)
                clean_row = {k: float(v) for k, v in row.items() if v.strip() != ""}
                
                producer.send(topic, value=clean_row)
                print(f"Envoyé -> Time: {clean_row.get('Time')} | Amount: {clean_row.get('Amount')}$")
                
                time.sleep(0.1) # 10 transactions par seconde
    except KeyboardInterrupt:
        print("\n🛑 Arrêt manuel du Producer.")
    finally:
        producer.flush()
        producer.close()
        print("✅ Producer arrêté.")

if __name__ == "__main__":
    main()