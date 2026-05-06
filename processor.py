"""
(2) PROCESSADOR — Consumidor/Produtor Kafka
Consome leituras brutas do tópico 'raw_temps', calcula a média
das últimas leituras numa janela de tempo, e publica o resultado
no tópico 'processed_temps'.
"""

import json
from datetime import datetime, timedelta
from collections import deque
from kafka import KafkaConsumer, KafkaProducer
from const import BROKER, TOPIC_RAW, TOPIC_PROCESSED

# Janela de tempo para cálculo da média (em segundos)
WINDOW_SECONDS = 120   # médias das últimas 2 horas simuladas (aqui: 2 minutos para demo)
MIN_SAMPLES    = 2     # mínimo de amostras para publicar uma média

def process():
    consumer = KafkaConsumer(
        TOPIC_RAW,
        bootstrap_servers=[BROKER],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='processor-group'
    )

    producer = KafkaProducer(
        bootstrap_servers=[BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print(f"[PROCESSOR] Iniciado.")
    print(f"[PROCESSOR] Consumindo: '{TOPIC_RAW}' → Publicando: '{TOPIC_PROCESSED}'")
    print(f"[PROCESSOR] Janela de cálculo: {WINDOW_SECONDS}s | Mínimo de amostras: {MIN_SAMPLES}\n")

    # Janela deslizante: guarda (timestamp, temperatura)
    window = deque()

    try:
        for msg in consumer:
            event = msg.value
            temp  = event['temperature']
            ts    = datetime.fromisoformat(event['timestamp'])

            print(f"[PROCESSOR] Recebido: {temp}°C às {ts.strftime('%H:%M:%S')}")

            # Adiciona à janela
            window.append((ts, temp))

            # Remove entradas mais antigas que a janela de tempo
            cutoff = ts - timedelta(seconds=WINDOW_SECONDS)
            while window and window[0][0] < cutoff:
                window.popleft()

            # Calcula estatísticas da janela atual
            if len(window) >= MIN_SAMPLES:
                temps  = [t for _, t in window]
                avg    = round(sum(temps) / len(temps), 2)
                mn     = round(min(temps), 2)
                mx     = round(max(temps), 2)
                count  = len(temps)

                processed = {
                    'average':       avg,
                    'min_temp':      mn,
                    'max_temp':      mx,
                    'sample_count':  count,
                    'window_seconds': WINDOW_SECONDS,
                    'timestamp':     datetime.now().isoformat()
                }

                producer.send(TOPIC_PROCESSED, value=processed)
                producer.flush()

                print(f"[PROCESSOR] Publicado → média: {avg}°C | "
                      f"min: {mn}°C | max: {mx}°C | "
                      f"amostras: {count}\n")

    except KeyboardInterrupt:
        print("\n[PROCESSOR] Encerrado pelo usuário.")
    finally:
        consumer.close()
        producer.close()

if __name__ == '__main__':
    process()
