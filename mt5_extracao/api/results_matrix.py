"""Validar e comparar › Matriz de resultados no MT5 Plus: ativo × timeframe × robô (``robots.matrix``).

A mesma matriz de ``mt5x panel`` e do "Painel de resultados" do Tk: cada célula é a execução MAIS RECENTE da
combinação, com situação (aprovado, reprovado, promissor, poucas operações, negativo, não confiável) e a origem do
número. O HTML é o de ``robots.panel.render``, a fotografia que a CLI grava. Só leitura: nada aqui roda teste, liga
robô ou envia ordem; as ações do painel vivo seguem no MT5 Extração.
"""
from .studies import StudyError


def _jsonable(value):
    # Mesmo conversor da saída --json da CLI.
    from mt5_extracao.cli import _jsonable as convert
    return convert(value)


def _build(config, db) -> dict:
    # Catálogo lido na hora, como `mt5x panel`: o estágio de cada robô muda com bateria e testes novos.
    from mt5_extracao.robots import matrix
    return matrix.build(db, config)


def counts(data: dict) -> dict:
    """``by_status`` de ``mt5x panel --json``."""
    out = {}
    for cell in data["cells"]:
        out[cell["status"]] = out.get(cell["status"], 0) + 1
    return out


def view(config, db) -> dict:
    data = _build(config, db)
    return _jsonable({**data, "by_status": counts(data)})


def positives(config, db, robot_key: str) -> dict:
    """Visão por robô: onde ele teve resultado positivo com operações suficientes, aprovadas primeiro."""
    from mt5_extracao.robots import matrix
    data = _build(config, db)
    if robot_key not in {r["key"] for r in data["robots"]}:
        raise StudyError("robo_ausente", "Robô não encontrado no catálogo.", 404)
    return _jsonable({"robot": robot_key, "items": matrix.positives(data, robot_key)})


def panel_html(config, db) -> dict:
    """A fotografia de ``mt5x panel`` (``panel.render``) como download, sem gravar em exports/."""
    from mt5_extracao.robots import panel
    data = _build(config, db)
    return {"html": panel.render(data), "cells": len(data["cells"])}
