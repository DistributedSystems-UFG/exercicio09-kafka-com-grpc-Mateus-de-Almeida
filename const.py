# Configuração do broker Kafka (rodando no Docker)
BROKER_ADDR = 'localhost'
BROKER_PORT  = '9092'
BROKER       = BROKER_ADDR + ':' + BROKER_PORT

# Tópicos Kafka
TOPIC_RAW       = 'raw_temps'        # sensor → processor
TOPIC_PROCESSED = 'processed_temps'  # processor → server

# Configuração do servidor gRPC
GRPC_HOST = 'localhost'
GRPC_PORT = '50051'

# Banco de dados local
DB_PATH = 'temperatures.db'
