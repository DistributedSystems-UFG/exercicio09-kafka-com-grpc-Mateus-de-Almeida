"""
(4) CLIENTE gRPC
Consulta o servidor de temperatura via gRPC.
Demonstra as três operações disponíveis:
  - GetLatest:  leitura mais recente
  - GetHistory: histórico das últimas N médias
  - GetStats:   estatísticas globais
"""

import grpc
import temperature_pb2
import temperature_pb2_grpc
from const import GRPC_HOST, GRPC_PORT

def print_separator(title):
    print(f"\n{'='*50}")
    print(f"  {title}")
    print('='*50)

def run():
    address = f"{GRPC_HOST}:{GRPC_PORT}"
    print(f"[CLIENT] Conectando ao servidor gRPC em {address}...")

    with grpc.insecure_channel(address) as channel:
        stub = temperature_pb2_grpc.TemperatureServiceStub(channel)

        # ── 1. Última leitura ──────────────────────────────────────
        print_separator("GetLatest — Leitura mais recente")
        try:
            resp = stub.GetLatest(temperature_pb2.EmptyRequest())
            print(f"  Média:       {resp.average:.2f}°C")
            print(f"  Mínima:      {resp.min_temp:.2f}°C")
            print(f"  Máxima:      {resp.max_temp:.2f}°C")
            print(f"  Amostras:    {resp.sample_count}")
            print(f"  Timestamp:   {resp.timestamp}")
        except grpc.RpcError as e:
            print(f"  [ERRO] {e.details()}")

        # ── 2. Histórico ───────────────────────────────────────────
        print_separator("GetHistory — Últimas 5 médias")
        try:
            resp = stub.GetHistory(temperature_pb2.HistoryRequest(limit=5))
            if not resp.records:
                print("  Nenhum histórico disponível ainda.")
            for i, r in enumerate(resp.records, 1):
                print(f"  [{i}] {r.timestamp[:19]} | "
                      f"média: {r.average:.2f}°C | "
                      f"min: {r.min_temp:.2f}°C | "
                      f"max: {r.max_temp:.2f}°C | "
                      f"amostras: {r.sample_count}")
        except grpc.RpcError as e:
            print(f"  [ERRO] {e.details()}")

        # ── 3. Estatísticas globais ────────────────────────────────
        print_separator("GetStats — Estatísticas gerais")
        try:
            resp = stub.GetStats(temperature_pb2.EmptyRequest())
            print(f"  Média geral:     {resp.overall_avg:.2f}°C")
            print(f"  Mínima global:   {resp.overall_min:.2f}°C")
            print(f"  Máxima global:   {resp.overall_max:.2f}°C")
            print(f"  Total registros: {resp.total_records}")
        except grpc.RpcError as e:
            print(f"  [ERRO] {e.details()}")

    print("\n[CLIENT] Consulta finalizada.\n")

if __name__ == '__main__':
    run()
