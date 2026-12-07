"""Régua de risco: traduz os níveis escolhidos pelo usuário em limites da carteira e de cada Expert.

Dois níveis de proteção, de 0 a 10:

- **Carteira**: o disjuntor da conta. O nível é a queda máxima da conta em % (0 = carteira parada, 10 = o máximo usado
  hoje). Dele saem o limite diário (nível × 0,2%) e o semanal (nível × 0,4%), medidos no patrimônio da conta pelo
  HDK_RiskGuard: quando um deles dispara, todos os Experts param.
- **Expert**: a parada individual, medida no resultado do próprio Expert. O nível é a queda máxima do Expert em % do
  capital; dele saem o risco por operação (nível × 0,1%, até 0,5%) e a perda diária do Expert (nível × 0,4%). Quando
  um Expert para, os outros seguem. O nível de um Expert nunca passa o da carteira.

Sem escolha manual, cada Expert recebe a sugestão nível da carteira ÷ √(número de Experts): com 4 Experts, carteira 10
dá 5 por Expert, carteira 4 dá 2 e carteira 2 dá 1. Nenhum limite passa o máximo usado hoje (0,5% por operação, 2% no
dia, 4% na semana e 10% de queda da conta): acima disso o sistema quebra.
"""
from datetime import datetime, timezone
import json
import math

from sqlalchemy import inspect, text

SCHEMA = "mt5x-regua-risco/1"
TABLE = "_risk_policy"
MAX_LEVEL = 10.0
MAX = dict(risk_pct=0.5, account_daily_pct=2.0, account_weekly_pct=4.0, account_drawdown_pct=10.0)


def _level(value, top=MAX_LEVEL):
    level = float(value)
    if not math.isfinite(level) or not 0 <= level <= top:
        raise ValueError(f"O nível da régua vai de 0 a {top:g}.")
    return round(level, 1)


def suggestion(portfolio, experts):
    """Nível sugerido para cada Expert: carteira ÷ √(número de Experts), sem passar o nível da carteira."""
    count = max(1, int(experts))
    return round(min(_level(portfolio), _level(portfolio) / math.sqrt(count)), 1)


def expert_limits(level):
    level = _level(level)
    return dict(level=level, drawdown_pct=level, risk_pct=round(min(MAX["risk_pct"], level * 0.1), 3),
                daily_pct=round(min(MAX["account_daily_pct"], level * 0.4), 2))


def interpret(portfolio, experts, chosen=None, pause_days=None):
    """Limites da carteira e de cada Expert. `experts` são as chaves; `chosen` guarda os níveis ajustados à mão.

    `pause_days` (hipótese em estudo): ao atingir a própria queda, o Expert pausa por esse número de dias corridos e
    volta com a referência zerada; None = parada até a liberação manual."""
    if pause_days is not None and (int(pause_days) != pause_days or not 1 <= pause_days <= 60):
        raise ValueError("A pausa do Expert vai de 1 a 60 dias corridos.")
    portfolio = _level(portfolio)
    chosen = chosen or {}
    base = suggestion(portfolio, len(experts) or 1)
    rows = {}
    for key in experts:
        level = chosen.get(key)
        level = base if level is None else min(_level(level), portfolio)
        rows[key] = dict(expert_limits(level), manual=key in chosen and chosen[key] is not None)
    return dict(schema=SCHEMA, portfolio=dict(level=portfolio, drawdown_pct=portfolio,
                                              daily_pct=round(portfolio * 0.2, 2), weekly_pct=round(portfolio * 0.4, 2)),
                experts=rows, suggestion=base, **({"pause_days": int(pause_days)} if pause_days else {}))


def _pct(value):
    return f"{value:g}".replace(".", ",") + "%"


def _money(value):
    return f"{value:,.0f}".replace(",", ".")


def explain(policy, capital, name=str):
    """Frases da régua: quanto cada limite significa em dinheiro e em operações perdedoras seguidas."""
    lines = []
    account = policy["portfolio"]
    if account["level"] <= 0:
        lines.append("Carteira parada: nenhum Expert abre operação.")
    else:
        lines.append(f"A carteira toda para ao perder {_pct(account['drawdown_pct'])} da conta "
                     f"({_money(capital * account['drawdown_pct'] / 100)}), ou {_pct(account['daily_pct'])} num dia "
                     f"e {_pct(account['weekly_pct'])} numa semana.")
    for key, row in policy["experts"].items():
        if row["level"] <= 0 or row["risk_pct"] <= 0:
            lines.append(f"{name(key)}: parado.")
            continue
        streak = int(row["drawdown_pct"] / row["risk_pct"])
        lines.append(f"{name(key)}: arrisca {_pct(row['risk_pct'])} por operação e para sozinho ao perder "
                     f"{_pct(row['drawdown_pct'])} ({_money(capital * row['drawdown_pct'] / 100)}), cerca de "
                     f"{streak} stops seguidos, ou {_pct(row['daily_pct'])} num dia.")
    return lines


def _schema(db):
    with db.engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS {TABLE} (name TEXT PRIMARY KEY, policy_json TEXT NOT NULL, "
                          "updated_at TEXT NOT NULL)"))


def save(db, name, portfolio, chosen):
    """Grava os níveis escolhidos (não os limites derivados: eles são recalculados para os Experts atuais)."""
    _schema(db)
    body = json.dumps(dict(schema=SCHEMA, portfolio=_level(portfolio),
                           experts={key: _level(value) for key, value in (chosen or {}).items() if value is not None}),
                      ensure_ascii=False, sort_keys=True)
    with db.engine.begin() as conn:
        conn.execute(text(f"DELETE FROM {TABLE} WHERE name=:n"), dict(n=name))
        conn.execute(text(f"INSERT INTO {TABLE} (name, policy_json, updated_at) VALUES (:n,:p,:u)"),
                     dict(n=name, p=body, u=datetime.now(timezone.utc).isoformat()))


def load(db, name):
    """Níveis gravados ({portfolio, experts}) ou None quando o usuário ainda não escolheu."""
    if db is None or not inspect(db.engine).has_table(TABLE):
        return None
    with db.engine.connect() as conn:
        row = conn.execute(text(f"SELECT policy_json FROM {TABLE} WHERE name=:n"), dict(n=name)).fetchone()
    if row is None:
        return None
    saved = json.loads(row[0])
    if saved.get("schema") != SCHEMA:
        raise ValueError("Régua de risco gravada em formato desconhecido.")
    return saved


# Filtros de mercado estudados para evitar quebras. Só vira filtro ativo o que passar por procura → validação →
# reserva medida uma vez; o resto fica visível como hipótese, com a evidência que já existe (EURUSD, matriz a647ffeb).
FILTER_STATUSES = {"adotado": "Adotado", "observado": "Observado, ainda não filtra", "pendente": "Hipótese pendente",
                   "reprovado": "Reprovado na reserva", "a_medir": "A medir"}
FILTERS = (
    dict(name="Volatilidade do dia (ATR, largura de Bollinger, amplitude)", status="observado",
         evidence="Acompanha o resultado do mesmo dia (+0,42 a +0,66) na procura e na validação, mas a medida do dia "
                  "anterior não antecipa: não serve para decidir a entrada."),
    dict(name="Volume de ticks muito abaixo da mediana", status="observado",
         evidence="27 e 28/10 tiveram 21–29% do volume mediano antes da trava: nos próprios ticks da DEMO, com spread "
                  "fixo em 20 pts nesses dois dias (anomalia do feed do servidor, não do mercado)."),
    dict(name="Spread acima do normal na entrada", status="pendente",
         evidence="Em 27–28/10 o spread da DEMO ficou em 20 pts (normal 0–1): a carteira perdeu 2.822 em 16 entradas "
                  "e todos os testes acertaram 33% contra 41%. O limite precisa ser fixado por custo, antes de medir."),
    dict(name="BbRsi só com ATR relativo ≥ 0,76", status="reprovado",
         evidence="Valeu na procura e na validação; na reserva, as operações que bloquearia renderam +385."),
    dict(name="Squeeze só com volatilidade 4h relativa ≤ 0,99", status="reprovado",
         evidence="Valeu na procura e na validação; na reserva, as operações que bloquearia renderam +865."),
    dict(name="Lado comprado × vendido", status="reprovado",
         evidence="A vantagem troca de lado entre os períodos (regime), então não vale como filtro fixo."),
    dict(name="Sem entradas às terças", status="pendente",
         evidence="Negativa na procura e na validação; precisa da reserva antes de valer."),
    dict(name="Bandas de Keltner × Bollinger (descolamento e cruzamento)", status="a_medir",
         evidence="Candidato proposto; entra no mesmo protocolo antes de bloquear qualquer entrada."),
)
