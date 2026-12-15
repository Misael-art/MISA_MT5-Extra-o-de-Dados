"""
Laboratório (Fase 16): analytics das operações dos robôs. Sem Tkinter e sem MetaTrader5: lê e grava a base.

Plano, decisões e andamento: docs/propostas/ANALYTICS_OPERACOES.md. O nome `analytics` (pacote e comando) é da
Fase 13 (contexto do mercado); este pacote é o das operações realizadas e simuladas.
"""

MIN_TRADES = 30               # [TRADE_ANALYTICS] min_trades_cell
# Versão das fórmulas de `metrics` (MT5 Plus §18.1.7). Mudança de fórmula muda a versão; resultado antigo não é
# reescrito. A versão 2 acrescenta a taxa sobre operações decididas (D16).
METRIC_VERSION = 2
