"""
(1) SENSOR SIMULADO — Produtor Kafka
Simula um sensor de temperatura que publica no tópico 'raw_temps'
sempre que há uma variação significativa (> 0.5°C) na leitura.
"""

import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from const import BROKER, TOPIC_RAW

# Parâmetros da simulação
TEMP_BASE       = 22.0   # temperatura inicial em °C
VARIATION_LIMIT = 5.0    # variação máxima aleatória
INTERVAL        = 1.0    # segundos entre leituras do sensor

def simulate_sensor():
    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"[SENSOR] Iniciado. Publicando em '{TOPIC_RAW}' | Broker: {BROKER}")

    current_temp = TEMP_BASE

    try:
        while True:
            # Gera nova leitura com variação aleatória pequena
            noise      = random.uniform(-1.0, 1.0)
            new_temp   = round(current_temp + noise, 2)

            # Garante que fique dentro de um range realista
            new_temp   = max(15.0, min(35.0, new_temp))

            current_temp = new_temp

    except KeyboardInterrupt:
        print("\n[SENSOR] Encerrado pelo usuário.")
    finally:
        producer.close()

if __name__ == '__main__':
    simulate_sensor()
