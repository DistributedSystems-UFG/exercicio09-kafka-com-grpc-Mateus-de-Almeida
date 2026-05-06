"""
(3) SERVIDOR gRPC + CONSUMIDOR KAFKA
Consome dados processados do tópico 'processed_temps',
armazena no SQLite, e serve consultas via gRPC.
Roda dois threads: um para consumir Kafka, outro para servir gRPC.
"""

import json
import sqlite3
import threading
from concurrent import futures
from datetime import datetime

import grpc
import temperature_pb2
import temperature_pb2_grpc

from kafka import KafkaConsumer
from const import BROKER, TOPIC_PROCESSED, GRPC_PORT, DB_PATH

# ─── Banco de dados SQLite ────────────────────────────────────────────────────

def init_db():
    """Cria a tabela se não existir."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute('''
        CREATE TABLE IF NOT EXISTS temperature_records (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            average      REAL    NOT NULL,
            min_temp     REAL    NOT NULL,
            max_temp     REAL    NOT NULL,
            sample_count INTEGER NOT NULL,
            timestamp    TEXT    NOT NULL
        )
    ''')
    conn.commit()
    conn.close()
    print(f"[SERVER] Banco de dados inicializado: {DB_PATH}")

def save_record(data: dict):
    """Insere um registro processado no banco."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute('''
        INSERT INTO temperature_records
            (average, min_temp, max_temp, sample_count, timestamp)
        VALUES (?, ?, ?, ?, ?)
    ''', (
        data['average'],
        data['min_temp'],
        data['max_temp'],
        data['sample_count'],
        data['timestamp']
    ))
    conn.commit()
    conn.close()

def get_latest(conn) -> dict | None:
    """Retorna o registro mais recente."""
    cur = conn.execute('''
        SELECT average, min_temp, max_temp, sample_count, timestamp
        FROM temperature_records
        ORDER BY id DESC LIMIT 1
    ''')
    row = cur.fetchone()
    if row:
        return dict(zip(['average','min_temp','max_temp','sample_count','timestamp'], row))
    return None

def get_history(conn, limit: int) -> list:
    """Retorna os últimos N registros."""
    cur = conn.execute('''
        SELECT average, min_temp, max_temp, sample_count, timestamp
        FROM temperature_records
        ORDER BY id DESC LIMIT ?
    ''', (limit,))
    rows = cur.fetchall()
    return [dict(zip(['average','min_temp','max_temp','sample_count','timestamp'], r)) for r in rows]

def get_stats(conn) -> dict | None:
    """Retorna estatísticas globais."""
    cur = conn.execute('''
        SELECT AVG(average), MIN(min_temp), MAX(max_temp), COUNT(*)
        FROM temperature_records
    ''')
    row = cur.fetchone()
    if row and row[3] > 0:
        return {
            'overall_avg':   round(row[0], 2),
            'overall_min':   round(row[1], 2),
            'overall_max':   round(row[2], 2),
            'total_records': row[3]
        }
    return None

# ─── Serviço gRPC ─────────────────────────────────────────────────────────────

class TemperatureServicer(temperature_pb2_grpc.TemperatureServiceServicer):

    def GetLatest(self, request, context):
        conn = sqlite3.connect(DB_PATH)
        rec  = get_latest(conn)
        conn.close()

        if not rec:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("Nenhum dado disponível ainda.")
            return temperature_pb2.TemperatureReply()

        print(f"[gRPC] GetLatest → {rec['average']}°C @ {rec['timestamp']}")
        return temperature_pb2.TemperatureReply(
            average      = rec['average'],
            min_temp     = rec['min_temp'],
            max_temp     = rec['max_temp'],
            sample_count = rec['sample_count'],
            timestamp    = rec['timestamp']
        )

    def GetHistory(self, request, context):
        limit = max(1, min(request.limit, 100))  # entre 1 e 100
        conn  = sqlite3.connect(DB_PATH)
        recs  = get_history(conn, limit)
        conn.close()

        print(f"[gRPC] GetHistory → retornando {len(recs)} registros")
        replies = [
            temperature_pb2.TemperatureReply(
                average      = r['average'],
                min_temp     = r['min_temp'],
                max_temp     = r['max_temp'],
                sample_count = r['sample_count'],
                timestamp    = r['timestamp']
            ) for r in recs
        ]
        return temperature_pb2.HistoryReply(records=replies)

    def GetStats(self, request, context):
        conn  = sqlite3.connect(DB_PATH)
        stats = get_stats(conn)
        conn.close()

        if not stats:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("Nenhuma estatística disponível ainda.")
            return temperature_pb2.StatsReply()

        print(f"[gRPC] GetStats → avg:{stats['overall_avg']}°C "
              f"min:{stats['overall_min']}°C max:{stats['overall_max']}°C "
              f"total:{stats['total_records']} registros")
        return temperature_pb2.StatsReply(
            overall_avg   = stats['overall_avg'],
            overall_min   = stats['overall_min'],
            overall_max   = stats['overall_max'],
            total_records = stats['total_records']
        )

# ─── Thread: consumidor Kafka ─────────────────────────────────────────────────

def kafka_consumer_thread():
    consumer = KafkaConsumer(
        TOPIC_PROCESSED,
        bootstrap_servers=[BROKER],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='server-group'
    )

    print(f"[SERVER] Consumidor Kafka aguardando '{TOPIC_PROCESSED}'...")

    for msg in consumer:
        data = msg.value
        save_record(data)
        print(f"[SERVER] Salvo no banco → média: {data['average']}°C | "
              f"amostras: {data['sample_count']} | ts: {data['timestamp']}")

# ─── Main ─────────────────────────────────────────────────────────────────────

def serve():
    init_db()

    # Inicia consumidor Kafka em background
    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()

    # Inicia servidor gRPC
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    temperature_pb2_grpc.add_TemperatureServiceServicer_to_server(
        TemperatureServicer(), server
    )
    server.add_insecure_port(f'[::]:{GRPC_PORT}')
    server.start()
    print(f"[SERVER] gRPC escutando na porta {GRPC_PORT}...\n")

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\n[SERVER] Encerrado.")
        server.stop(0)

if __name__ == '__main__':
    serve()
