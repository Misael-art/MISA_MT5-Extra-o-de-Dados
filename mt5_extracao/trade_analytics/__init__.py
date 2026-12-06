"""
Laboratório (Fase 16): analytics das operações dos robôs. Sem Tkinter e sem MetaTrader5: lê e grava a base.

Plano, decisões e andamento: docs/propostas/ANALYTICS_OPERACOES.md. O nome `analytics` (pacote e comando) é da
Fase 13 (contexto do mercado); este pacote é o das operações realizadas e simuladas.
"""

# Transição de I/O revisada. Os dois arquivos têm as mesmas fórmulas e o mesmo
# envelope. Qualquer outro hash, campo da assinatura ou payload exige recálculo.
FEATURE_CACHE_PREDECESSORS = {
    "87a9ab6e184cadd28689ab609dc1c8cd17a9fedf8868dcd43dc68e82c3ec350c":
        "9b94ffc8152d59906ad93ffca047d75d25bf56d6f99f47e3e5221f2467518348",
}
