"""API local do MT5 Plus (especificação docs/propostas/MT5_PLUS_ESPECIFICACAO.md, §5 e §13.4).

FastAPI + Uvicorn em 127.0.0.1, chave aleatória por sessão, conferência de Host e Origin. Esta entrega é
somente leitura: nenhuma rota envia, altera ou cancela ordens (INV-1), e o acesso ao MetaTrader 5 passa
pelo backend único (`mt5_backend.get_mt5`, INV-2).

    python -m mt5_extracao.api            # sobe a API e abre o navegador com a chave da sessão
    python -m mt5_extracao.api --no-browser --port 0
"""
