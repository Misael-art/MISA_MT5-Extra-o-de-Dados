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

from dataclasses import dataclass, replace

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
    Topic("quote", CONFLATABLE, "Bid, ask e última vela observada", ("instance", "symbol", "timeframe"),
          available=True, phase="F5", interval_s=0.04),
    Topic("watch", CONFLATABLE, "Cotação da lista de observação", ("instance", "symbol"),
          available=True, phase="F5", interval_s=0.5),
    Topic("chart", CONFLATABLE, "Painel da grade de gráficos do terminal", ("instance", "symbol", "timeframe"),
          available=True, phase="F5", interval_s=0.5),
    Topic("depth", CONFLATABLE, "Livro amostrado, relógio local", ("instance", "symbol", "timeframe"),
          available=True, phase="F5", interval_s=0.2),
    Topic("tape", CONFLATABLE, "Retrato da fita e totais apurados no servidor", ("instance", "symbol", "timeframe"),
          available=True, phase="F5", interval_s=0.25),
    Topic("ticks", MARKET_SEQUENCE, "Ticks do símbolo", ("instance", "symbol"), phase="F5"),
    Topic("bars", MARKET_SEQUENCE, "Barra em formação", ("instance", "symbol", "timeframe"), phase="F5"),
    Topic("intents", DURABLE, "Somente intents:simulacao. Executor nativo pendente.", ("instance",), available=True, phase="F6"),
)}


def market_pace(topic, pace):
    """Presets fechados por inscrição. Nenhum valor livre altera o relógio do serviço."""
    if pace == "standard":
        return topic
    if pace == "fast":
        intervals = {"quote": .020, "depth": .080, "tape": .100}
    elif pace == "eco":
        intervals = {"quote": .100, "depth": .400, "tape": .500}
    else:
        raise ValueError("Selecione um ritmo de leitura da mesa.")
    return replace(topic, interval_s=intervals[topic.name]) if topic.name in intervals else topic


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
