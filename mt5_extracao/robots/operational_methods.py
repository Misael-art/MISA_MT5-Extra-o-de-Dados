"""Métodos do Pilar Operacional que o Expert selecionado executa no MT5.

    profile = operational_methods.profile(robot)        # entradas, saídas/proteções e filtros, com motivo
    problems = operational_methods.validate(robot, selection, values)
    values = operational_methods.apply(robot, selection, values)

Com contrato 2, o perfil declarado vem antes da leitura do fonte. Sem esse perfil,
o motor, as regras e o sinal continuam sendo lidos do Expert instalado. Uma
capacidade sem executor nativo aparece como indisponível, com o motivo, e
capacidades exclusivas da re-simulação ficam separadas em `research`.
"""
from dataclasses import dataclass, field
import hashlib
import json
import math
import re
from pathlib import Path

from . import mql

KEY = "__operational_methods"
VERSION = 1

AVAILABLE, FIXED, UNAVAILABLE, RESEARCH = "disponível", "regra do Expert", "indisponível", "somente pesquisa"
ENTRY, EXIT, FILTER = "entry", "exit", "filter"
SLOT_LABELS = {ENTRY: "Entrada", EXIT: "Saída e proteção", FILTER: "Filtro"}

ENGINE_FILE = "HDK_StrategyRobot.mqh"
MARKET_ONLY = ("O motor HDK_StrategyRobot envia somente ordem a mercado na abertura seguinte ao sinal "
               "(TryEnter → CHDKSafeExecutor.Open). Ordens pendentes exigem um executor nativo que este Expert não tem.")
GRADIENT_RESEARCH = ("O gradiente linear existe apenas na re-simulação do Laboratório (motor Python). "
                     "Nenhum Expert nativo instalado envia os níveis ao Strategy Tester.")
NO_STRATEGY = "Este Expert não toma decisões automáticas de entrada."
PACKAGE = ("Este Expert usa a composição nativa revisada. Configure os métodos pelo pacote de preset "
           "(Robôs → Preset → revisão Manual).")

# Pilar Operacional: nomes estáveis dos modos (registry.MODULE_PARAMETERS e catálogo §6).
ENTRIES = (("market_next_open", "A mercado na abertura seguinte"), ("limit", "Ordem limite"),
           ("stop", "Ordem stop"), ("stop_limit", "Ordem stop-limit"), ("linear_gradient", "Gradiente linear"))
EXITS = (("initial_stop", "Stop inicial"), ("target", "Alvo"), ("trailing_atr", "Trailing stop (ATR)"),
         ("signal_guard", "Stop guiado pelo sinal"), ("breakeven", "Break-even"), ("partial", "Parcial"),
         ("signal_exit", "Saída por sinal"), ("time_exit", "Saída por tempo"), ("session_exit", "Saída no fim da sessão"))
FILTERS = (("entry_calendar", "Calendário de entradas"),)
LABELS = dict(ENTRIES + EXITS + FILTERS)
LABELS.update(gradiente_dinamico="Gradiente com ATR fixado na entrada",
              gradiente_direcional="Gradiente direcional",
              gradient_lot_vector="Gradiente com vetor de lotes",
              harmonic_cash="Gradiente harmônico à vista")


@dataclass(frozen=True)
class Param:
    input: str
    label: str
    type: str
    default: str
    positive: bool = False          # quando o método está ligado, 0 significa desligado no Expert

    @property
    def domain(self):
        integer = self.type in mql_ints()
        if self.type == "bool":
            return "true ou false"
        base = "inteiro" if integer else "número"
        return f"{base} {'maior que zero' if self.positive else 'maior ou igual a zero'}"


@dataclass(frozen=True)
class Method:
    key: str
    slot: str
    status: str
    reason: str = ""
    params: tuple = ()
    toggle: str = ""                # input que desliga o método com o valor `off`
    off: str = "0"
    detail: str = ""

    @property
    def label(self):
        return LABELS[self.key]

    @property
    def optional(self):
        return self.status == AVAILABLE and (bool(self.toggle) or self.slot == FILTER)


@dataclass(frozen=True)
class Profile:
    robot: str
    engine: str
    methods: tuple
    research: tuple = ()
    notes: tuple = field(default_factory=tuple)

    def get(self, key):
        return next((item for item in self.methods if item.key == key), None)

    def slot(self, slot):
        return [item for item in self.methods if item.slot == slot]

    def to_dict(self):
        return dict(robot=self.robot, engine=self.engine, notes=list(self.notes), methods=[
            dict(key=m.key, label=m.label, slot=m.slot, status=m.status, reason=m.reason, detail=m.detail,
                 toggle=m.toggle or None, params=[dict(input=p.input, label=p.label, type=p.type, default=p.default,
                                                       domain=p.domain) for p in m.params])
            for m in self.methods], research=[dict(key=m.key, label=m.label, reason=m.reason, status=m.status)
                                              for m in self.research])


RESEARCH_METHODS = (
    Method("linear_gradient", ENTRY, RESEARCH, GRADIENT_RESEARCH),
    Method("gradiente_dinamico", ENTRY, RESEARCH,
           "Re-simulação com ATR da barra anterior à entrada e espaçamento fixado no ciclo."),
    Method("gradiente_direcional", ENTRY, RESEARCH,
           "Re-simulação de adições a favor com stop móvel do conjunto."),
    Method("gradient_lot_vector", ENTRY, RESEARCH,
           "Projeção nominal de risco com volume declarado por nível."),
    Method("harmonic_cash", ENTRY, RESEARCH,
           "Projeção nominal de caixa, estoque e patrimônio para ações e ETFs da B3."),
)


def mql_ints():
    return {"int", "uint", "long", "ulong", "short", "ushort", "char", "uchar"}


def _sources(robot):
    result = {}
    for name in dict.fromkeys([robot.path, *getattr(robot, "files", [])]):
        path = Path(name)
        if path.suffix.lower() in (".mq5", ".mqh") and path.is_file():
            result[path.name] = mql.read_text(path).replace("\r\n", "\n")
    return result


def _strip_comments(text):
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return re.sub(r"//[^\n]*", "", text)


def _function(text, name):
    match = re.search(rf"\b{name}\s*\([^)]*\)\s*\{{", text)
    if not match:
        return ""
    depth, index = 1, match.end()
    while index < len(text) and depth:
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        index += 1
    return text[match.end():index - 1]


def _assigned(body, target):
    """Expressões atribuídas a `target` (ex.: rules.max_bars), sem a parte de comparação."""
    return [m.group(1).strip() for m in re.finditer(rf"\b{re.escape(target)}\s*=(?!=)\s*([^;]+);", body)]


def _inputs_in(body, expressions, inputs, depth=1):
    found = []
    for expression in expressions:
        for name in re.findall(r"\bInp\w+", expression):
            if name in inputs and name not in found:
                found.append(name)
        if depth:
            for local in set(re.findall(r"\b([a-z_]\w*)\b", expression)) - {"b", "i", "s", "rules", "true", "false"}:
                deeper = re.findall(rf"\b(?:double|int|long)\s+{local}\s*=\s*([^;]+);", body)
                for name in _inputs_in(body, deeper, inputs, depth - 1):
                    if name not in found:
                        found.append(name)
    return found


def _param(robot, name, positive=False):
    item = next(i for i in robot.inputs if i.name == name)
    return Param(name, item.comment or name, item.type, str(item.default), positive)


def profile(robot):
    """Capacidades operacionais do Expert lidas do fonte instalado."""
    from . import catalog
    unavailable = lambda key, slot, reason: Method(key, slot, UNAVAILABLE, reason)
    if robot.kind != catalog.MQL5:
        reason = "Estratégias Python rodam na re-simulação; o preset do Expert vale para robôs MQL5."
        return Profile(robot.key, "python", tuple(unavailable(k, ENTRY, reason) for k, _ in ENTRIES), RESEARCH_METHODS)
    from . import agent_profile
    declared = agent_profile.as_operational(robot)
    if declared is not None:
        return declared
    from ..presets import NATIVE_PRESET_KEYS
    sources = _sources(robot) if robot.has_source else {}
    main = _strip_comments(sources.get(Path(robot.path).name, ""))
    engine = ENGINE_FILE in sources
    research = RESEARCH_METHODS
    if not engine or "StrategySignal" not in main:
        reason = PACKAGE if robot.key in NATIVE_PRESET_KEYS else NO_STRATEGY
        methods = tuple(unavailable(key, ENTRY, reason) for key, _ in ENTRIES)
        methods += tuple(unavailable(key, EXIT, reason) for key, _ in EXITS)
        methods += tuple(unavailable(key, FILTER, reason) for key, _ in FILTERS)
        return Profile(robot.key, "pacote nativo" if reason == PACKAGE else "sem estratégia", methods, research)

    inputs = {item.name for item in robot.inputs}
    rules = _function(main, "StrategyRules")
    signal = _function(main, "StrategySignal")
    methods = [Method("market_next_open", ENTRY, AVAILABLE, detail="Ordem a mercado com stop e alvo anexados.")]
    methods += [unavailable(key, ENTRY, MARKET_ONLY) for key in ("limit", "stop", "stop_limit")]
    methods.append(unavailable("linear_gradient", ENTRY, GRADIENT_RESEARCH))

    stops = _assigned(signal, "s.stop_long") + _assigned(signal, "s.stop_short")
    methods.append(Method("initial_stop", EXIT, FIXED,
                          "O stop do sinal é obrigatório: o motor recusa entrada sem stop válido.",
                          tuple(_param(robot, n) for n in _inputs_in(signal, stops, inputs)),
                          detail="Stop anexado à ordem, calculado pela estratégia na barra do sinal."))

    targets = _assigned(signal, "s.target_long")
    target_r = _assigned(rules, "rules.target_r")
    if targets:
        toggle = next((n for n in re.findall(r"\(\s*(Inp\w+)\s*>\s*0\s*\)", targets[0]) if n in inputs), "")
        names = _inputs_in(signal, targets, inputs)
        methods.append(Method("target", EXIT, AVAILABLE if toggle else FIXED,
                              "" if toggle else "O alvo vem do sinal da estratégia e não pode ser removido.",
                              tuple(_param(robot, n, positive=n == toggle) for n in names), toggle,
                              detail="Alvo anexado à ordem pelo nível do sinal."))
    elif target_r and target_r[0] in inputs:
        methods.append(Method("target", EXIT, AVAILABLE, params=(_param(robot, target_r[0], True),), toggle=target_r[0],
                              detail="Alvo em múltiplos do risco inicial."))
    else:
        methods.append(unavailable("target", EXIT, "A estratégia não define alvo; a saída depende das demais regras."))

    trailing = _assigned(rules, "rules.trailing_atr")
    if trailing and trailing[0] in inputs:
        methods.append(Method("trailing_atr", EXIT, AVAILABLE, params=(_param(robot, trailing[0], True),),
                              toggle=trailing[0], detail="Stop móvel a N × ATR do fechamento, só a favor."))
    else:
        methods.append(unavailable("trailing_atr", EXIT, "O Expert não expõe trailing por ATR."))

    if "g_guard_long" in signal:
        guard = _assigned(signal, "g_guard_long")
        methods.append(Method("signal_guard", EXIT, FIXED, "O nível guiado faz parte do sinal da estratégia.",
                              tuple(_param(robot, n) for n in _inputs_in(signal, guard, inputs)),
                              detail="Aproxima o stop do nível calculado pelo sinal; nunca amplia o risco."))
    else:
        methods.append(unavailable("signal_guard", EXIT, "A estratégia não calcula um nível de stop guiado."))

    partial = _assigned(rules, "rules.partial_r")
    fraction = _assigned(rules, "rules.partial_fraction")
    breakeven = _assigned(rules, "rules.breakeven_after_partial")
    if partial:
        detail = f"Realiza {fraction[0] if fraction else '?'} da posição em {partial[0]} × risco."
        methods.append(Method("partial", EXIT, FIXED, "A parcial é fixa no código desta estratégia.", detail=detail))
    else:
        methods.append(unavailable("partial", EXIT, "O Expert não realiza parcial."))
    if breakeven and breakeven[0] == "true":
        methods.append(Method("breakeven", EXIT, FIXED, "O break-even ocorre somente após a parcial confirmada.",
                              detail="Stop no preço de entrada depois da parcial."))
    else:
        methods.append(unavailable("breakeven", EXIT, "O Expert não move o stop para a entrada."))

    if _assigned(signal, "s.exit_long"):
        methods.append(Method("signal_exit", EXIT, FIXED, "A saída por sinal é regra da estratégia.",
                              detail="Fecha na barra em que o sinal de saída confirma."))
    else:
        methods.append(unavailable("signal_exit", EXIT, "A estratégia não emite sinal de saída."))
    bars = _assigned(rules, "rules.max_bars")
    if bars and bars[0] in inputs:
        methods.append(Method("time_exit", EXIT, AVAILABLE, params=(_param(robot, bars[0], True),), toggle=bars[0],
                              detail="Fecha após N barras na operação."))
    else:
        methods.append(unavailable("time_exit", EXIT, "O Expert não expõe saída por tempo."))
    session = _assigned(rules, "rules.eod_exit")
    if session and session[0] == "true":
        methods.append(Method("session_exit", EXIT, FIXED, "A estratégia zera no fim do dia por definição.",
                              detail="Zera antes do fim da sessão e não entra na última barra."))
    else:
        methods.append(unavailable("session_exit", EXIT, "O Expert não zera no fim da sessão."))
    methods.append(Method("entry_calendar", FILTER, AVAILABLE,
                          detail="Faixas de horário e dias filtram novas ordens no wrapper do aplicativo."))
    notes = ("Stops, alvos e saídas seguem o motor HDK_StrategyRobot do Expert instalado.",)
    return Profile(robot.key, "HDK_StrategyRobot", tuple(methods), research, notes)


def default_selection(robot, values=None):
    prof = profile(robot)
    values = dict(values or {})
    defaults = {i.name: str(i.default) for i in robot.inputs}
    exits = {}
    for method in prof.slot(EXIT):
        if method.optional:
            current = values.get(method.toggle, defaults.get(method.toggle, method.off))
            exits[method.key] = not _is_off(current, method.off)
    entry = next((m.key for m in prof.slot(ENTRY) if m.status == AVAILABLE), None)
    return dict(version=VERSION, entry=entry, exits=exits, filters={"entry_calendar": False})


def _is_off(value, off):
    try:
        return float(str(value).replace(",", ".")) == float(off)
    except ValueError:
        return str(value).strip() == off


def validate(robot, selection, values):
    """Motivos, em português, que impedem salvar a combinação."""
    prof = profile(robot)
    problems = []
    if type(selection) is not dict or selection.get("version") != VERSION:
        return ["Combinação de métodos em formato desconhecido; reabra o editor do preset."]
    entry = prof.get(selection.get("entry"))
    if entry is None or entry.slot != ENTRY:
        problems.append("Escolha um método de entrada disponível para este Expert.")
    elif entry.status != AVAILABLE:
        problems.append(f"{entry.label}: {entry.reason}")
    for key, enabled in (selection.get("exits") or {}).items():
        method = prof.get(key)
        if method is None or method.slot != EXIT:
            problems.append(f"Método de saída desconhecido: {key}.")
        elif not method.optional:
            if enabled is not True or method.status != FIXED:
                problems.append(f"{method.label}: {method.reason or 'indisponível neste Expert.'}")
        elif enabled:
            value = values.get(method.toggle, "")
            try:
                number = float(str(value).replace(",", "."))
            except ValueError:
                number = math.nan
            if not math.isfinite(number) or number <= 0:
                problems.append(f"{method.label} ligado exige {method.toggle} maior que zero.")
    for key, enabled in (selection.get("filters") or {}).items():
        method = prof.get(key)
        if method is None or method.slot != FILTER or enabled and method.status != AVAILABLE:
            problems.append(f"{LABELS.get(key, key)}: indisponível neste Expert.")
    partial, target = prof.get("partial"), prof.get("target")
    if (partial is not None and partial.status == FIXED and target is not None and target.toggle
            and (selection.get("exits") or {}).get("target")):
        match = re.search(r"em ([\d.]+) ×", partial.detail)
        try:
            level, wanted = float(match.group(1)), float(values.get(target.toggle, "0"))
        except (AttributeError, ValueError):
            level, wanted = None, None
        if level is not None and wanted is not None and wanted <= level:
            problems.append(f"O alvo ({wanted:g} R) precisa ficar acima da parcial fixa em {level:g} R.")
    return problems


def apply(robot, selection, values):
    """Valores efetivos do preset: métodos desligados levam o input ao valor neutro do Expert."""
    prof = profile(robot)
    result = dict(values)
    for key, enabled in (selection.get("exits") or {}).items():
        method = prof.get(key)
        if method is not None and method.optional and not enabled:
            result[method.toggle] = method.off
    return result


def revision(selection, values, calendar=None):
    data = dict(selection=selection, values=dict(sorted(values.items())), calendar=calendar)
    return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


def saved(robot, preset):
    data = (robot.presets.get(preset) or {}).get(KEY) if preset else None
    return data if isinstance(data, dict) else None


def describe(robot, selection):
    """Resumo legível da combinação, na ordem do Pilar Operacional."""
    prof = profile(robot)
    parts = [LABELS.get(selection.get("entry"), "Entrada indefinida")]
    for method in prof.slot(EXIT):
        if method.status == FIXED or method.optional and (selection.get("exits") or {}).get(method.key):
            parts.append(method.label)
    if (selection.get("filters") or {}).get("entry_calendar"):
        parts.append(LABELS["entry_calendar"])
    return " · ".join(parts)
