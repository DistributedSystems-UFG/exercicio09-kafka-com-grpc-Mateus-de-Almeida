# Sistema de Monitoramento de Temperatura
### Kafka (Pub/Sub) + gRPC (Cliente/Servidor)

## Pré-requisitos

- Python
- Docker Desktop rodando (estou rodando num windows, para usar o kafka, o jeito mais fácil foi usar docker)
- Kafka já rodando no Docker (porta 9092)

---

## 1. Instalar dependências Python

```bash
pip install kafka-python grpcio grpcio-tools
```

---

## 2. Compilar o arquivo .proto

Na pasta do projeto:

```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. temperature.proto
```

Isso gera dois arquivos:
- `temperature_pb2.py`
- `temperature_pb2_grpc.py`

---

## 3. Verificar os tópicos Kafka

Crie os tópicos manualmente (se ainda não existirem):

```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic raw_temps --partitions 1 --replication-factor 1

docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic processed_temps --partitions 1 --replication-factor 1
```

---

## 4. Rodar o sistema — abra 4 terminais

### Terminal 1 — Servidor gRPC (rode primeiro)
```bash
python server.py
```

### Terminal 2 — Processador (rode segundo)
```bash
python processor.py
```

### Terminal 3 — Sensor (rode terceiro)
```bash
python sensor.py
```

### Terminal 4 — Cliente (rode após alguns segundos)
```bash
python client.py
```

---
