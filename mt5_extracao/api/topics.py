"""Registro único dos tópicos do streaming do MT5 Plus, com classe (especificação §9.2 e §18.1.3).

Classe decide o que o servidor pode fazer com mensagens atrasadas:

- ``estado_conflavel``: só o último estado importa; deltas intermediários podem ser descartados;
- ``sequencia_de_mercado``: o backend consome toda a sequência; a redução acontece só no desenho;
- ``trilha_duravel``: sequência por tópico, gravada antes da publicação, retomada por ``seq`` sem lacuna;
  nunca descartada.

Um tópico tem nome base e, quando for por instância/símbolo, parâmetros separados por ``:``
(``account:principal``, ``ticks:principal:WINZ26``). ``available`` diz se esta entrega publica o tópico;
os demais aparecem para o cliente como indisponíveis, com a fase que os entrega.
"""
from __future__ import annotations

from dataclasses import dataclass

CONFLATABLE = "estado_conflavel"
MARKET_SEQUENCE = "sequencia_de_mercado"
DURABLE = "trilha_duravel"
CLASSES = (CONFLATABLE, MARKET_SEQUENCE, DURABLE)


@dataclass(frozen=True)
class Topic:
    name: str
    topic_class: str
    description: str
    params: tuple = ()             # nomes dos parâmetros depois do nome base
    available: bool = False
    phase: str = ""
    interval_s: float = 1.0        # cadência de verificação de mudanças (estado conflável)

    def to_dict(self) -> dict:
        return {"name": self.name, "class": self.topic_class, "description": self.description,
                "params": list(self.params), "available": self.available, "phase": self.phase,
                "interval_s": self.interval_s}


TOPICS = {topic.name: topic for topic in (
    Topic("health", CONFLATABLE, "Saúde da API e da sessão", available=True, phase="F0", interval_s=5.0),
    Topic("terminal", CONFLATABLE, "Estado da ponte e do terminal MT5", available=True, phase="F1"),
    Topic("account", CONFLATABLE, "Conta: saldo, patrimônio, margem", ("instance",), available=True, phase="F1"),
    Topic("positions", CONFLATABLE, "Posições abertas", ("instance",), available=True, phase="F1"),
    Topic("orders", CONFLATABLE, "Ordens pendentes", ("instance",), available=True, phase="F1"),
    Topic("activity", DURABLE, "Eventos da API (sessão, conexão, erros)", available=True, phase="F1"),
    Topic("equity", CONFLATABLE, "Última amostra de patrimônio confirmada na base", ("instance",), available=True, phase="F3"),
    Topic("jobs", CONFLATABLE, "Trabalhos desta sessão e cancelamentos em andamento", available=True, phase="F2"),
    Topic("alerts", DURABLE, "Alertas disparados", phase="F9"),
    Topic("ticks", MARKET_SEQUENCE, "Ticks do símbolo", ("instance", "symbol"), phase="F5"),
    Topic("bars", MARKET_SEQUENCE, "Barra em formação", ("instance", "symbol", "timeframe"), phase="F5"),
    Topic("intents", DURABLE, "Somente intents:simulacao. Executor nativo pendente.", ("instance",), available=True, phase="F6"),
)}


class UnknownTopic(ValueError):
    pass


def resolve(full_name: str) -> tuple:
    """``"account:principal"`` → (Topic, {"instance": "principal"}). Recusa nome ou aridade desconhecidos."""
    if not isinstance(full_name, str) or not full_name or len(full_name) > 120:
        raise UnknownTopic("Tópico inválido.")
    base, *values = full_name.split(":")
    topic = TOPICS.get(base)
    if topic is None:
        raise UnknownTopic(f"Tópico desconhecido: {base[:40]}")
    if len(values) != len(topic.params) or any(not value for value in values):
        raise UnknownTopic(f"O tópico {base} espera {len(topic.params)} parâmetro(s): "
                           + (", ".join(topic.params) or "nenhum"))
    return topic, dict(zip(topic.params, values))


def may_drop(topic: Topic) -> bool:
    """Só estado conflável pode perder deltas intermediários (backpressure, §9.2)."""
    return topic.topic_class == CONFLATABLE


def catalog() -> list:
    return [topic.to_dict() for topic in TOPICS.values()]
