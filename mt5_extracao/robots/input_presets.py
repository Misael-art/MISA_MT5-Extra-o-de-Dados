"""Presets de inputs para Experts que expõem parâmetros diretamente."""
from dataclasses import dataclass
from datetime import timedelta
import json
import math
import re

from sqlalchemy import inspect, text


CALENDAR = "__entry_calendar"
_TABLE = "_robot_input_presets"
_TIME = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])")


def _minute(value):
    match = _TIME.fullmatch(value.strip())
    if match is None:
        raise ValueError("Informe horários no formato HH:MM, entre 00:00 e 23:59.")
    hour, minute = map(int, match.groups())
    return 60 * hour + minute


@dataclass(frozen=True)
class EntryCalendar:
    ranges: tuple
    weekdays: tuple
    month_days: tuple

    @classmethod
    def parse(cls, ranges, weekdays, month_days):
        windows = []
        for value in filter(None, (part.strip() for part in ranges.split(","))):
            start, separator, end = value.partition("-")
            if not separator:
                raise ValueError("Separe início e fim com hífen e as faixas com vírgula.")
            windows.append((_minute(start), _minute(end)))
        try:
            days = sorted({int(day.strip()) for day in month_days.split(",")}) if month_days.strip() else list(range(1, 32))
        except ValueError as error:
            raise ValueError("Informe dias do mês separados por vírgula ou deixe em branco.") from error
        return cls.from_dict(dict(ranges=windows or [(0, 0)], weekdays=list(weekdays), month_days=days))

    @classmethod
    def from_dict(cls, data):
        try:
            windows = tuple(tuple(pair) for pair in data["ranges"])
            weekdays, days = map(tuple, (data["weekdays"], data["month_days"]))
            if (not 1 <= len(windows) <= 24 or any(len(pair) != 2 for pair in windows)
                    or any(type(x) is not int or not 0 <= x < 1440 for pair in windows for x in pair)
                    or any(a == b for a, b in windows) and len(windows) != 1
                    or not weekdays or any(type(x) is not int or not 0 <= x <= 6 for x in weekdays)
                    or not days or any(type(x) is not int or not 1 <= x <= 31 for x in days)):
                raise ValueError
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Confira as faixas de entrada, os dias da semana e os dias de 1 a 31.") from error
        return cls(tuple(sorted(set(windows))), tuple(sorted(set(weekdays))), tuple(sorted(set(days))))

    def to_dict(self):
        return dict(ranges=[list(window) for window in self.ranges], weekdays=list(self.weekdays),
                    month_days=list(self.month_days))

    def allows(self, stamp):
        minute = stamp.hour * 60 + stamp.minute
        for start, end in self.ranges:
            if not (start == end or start <= minute < end or start > end and (minute >= start or minute < end)):
                continue
            anchor = stamp - timedelta(days=1) if start > end and minute < end else stamp
            if anchor.weekday() in self.weekdays and anchor.day in self.month_days:
                return True
        return False

    def ranges_text(self):
        def stamp(minute):
            return f"{minute // 60:02d}:{minute % 60:02d}"
        return "" if self.ranges == ((0, 0),) else ", ".join(f"{stamp(a)}-{stamp(b)}" for a, b in self.ranges)

    def mql_gate(self):
        minutes = ", ".join(f"{{{start},{end}}}" for start, end in self.ranges)
        weekdays = sum(1 << day for day in self.weekdays)
        days = sum(1 << (day - 1) for day in self.month_days)
        return f"""
bool MT5X_CalendarAllows() {{
  const int windows[{len(self.ranges)}][2]={{{minutes}}};
  datetime now=TimeCurrent(); MqlDateTime today={{}}; if(!TimeToStruct(now,today)) return false;
  int minute=today.hour*60+today.min;
  for(int i=0;i<ArrayRange(windows,0);i++) {{
    int a=windows[i][0], b=windows[i][1];
    if(!(a==b || (a<=minute && minute<b) || (a>b && (minute>=a || minute<b)))) continue;
    MqlDateTime day=today;
    if(a>b && minute<b && !TimeToStruct(now-86400,day)) return false;
    if(!((({weekdays} >> ((day.day_of_week+6)%7))&1) && (({days} >> (day.day-1))&1))) continue;
    return true;
  }}
  return false;
}}
"""


def calendar_for(robot, preset):
    data = robot.presets.get(preset, {}).get(CALENDAR)
    return EntryCalendar.from_dict(data) if data is not None else None


def editable_inputs(robot):
    # Credenciais e identificadores de destinatário não pertencem a um preset de pesquisa.
    return {item.name: item for item in robot.inputs
            if not re.search(r"password|passwd|token|secret|chat_?id|api_?key", item.name, re.I)}


def choices(robot, item):
    if item.type == "ENUM_TIMEFRAMES":
        from mt5_extracao.timeframes import Timeframe
        return {"PERIOD_CURRENT": 0, **{f"PERIOD_{frame.name}": frame.mt5 for frame in Timeframe}}
    return robot.enums.get(item.type, {})


def changed_values(robot, supplied, initial):
    from . import controls
    inputs = editable_inputs(robot)
    result = {}
    for name, raw in supplied.items():
        item = inputs[name]
        if raw == initial[name]:
            continue
        values = choices(robot, item)
        value = str(values[raw]) if raw in values else controls._input_value(robot, item, raw)
        if len(value) > 1000 or any(char in value for char in "\r\n\0") or "||" in raw:
            raise ValueError(f"Valor inválido em {name}.")
        if item.type in {"double", "float"}:
            try:
                if not math.isfinite(float(value)):
                    raise ValueError
            except ValueError as error:
                raise ValueError(f"{name} exige um número finito.") from error
        elif item.type in {"int", "uint", "long", "ulong", "short", "ushort", "char", "uchar"}:
            if re.fullmatch(r"[+-]?\d+", value) is None or (item.type.startswith("u") and int(value) < 0):
                raise ValueError(f"{name} exige um inteiro compatível com {item.type}.")
        elif item.type == "bool" and value not in {"true", "false"}:
            raise ValueError(f"{name} exige true ou false.")
        elif values and value not in {str(x) for x in values.values()}:
            raise ValueError(f"Escolha uma opção disponível em {name}.")
        result[name] = value
    return result


def load(db):
    if db is None or getattr(db, "engine", None) is None or not inspect(db.engine).has_table(_TABLE):
        return {}
    with db.engine.connect() as conn:
        rows = conn.execute(text(f"SELECT robot_key, name, config_json FROM {_TABLE} ORDER BY name")).mappings()
        output = {}
        for row in rows:
            output.setdefault(row["robot_key"], {})[row["name"]] = json.loads(row["config_json"])
    return output


def save(db, robot, name, values, calendar, methods=None):
    """Grava uma revisão imutável: inputs, calendário e combinação de métodos operacionais."""
    from .controls import DEFAULT_PRESET
    from . import operational_methods
    name = name.strip()
    if not name or len(name) > 80 or any(char in name for char in "\r\n\0") or name.casefold() in {
            DEFAULT_PRESET.casefold(), *(key.casefold() for key in robot.presets)}:
        raise ValueError("Escolha um nome novo para o preset, com até 80 caracteres.")
    if set(values) - editable_inputs(robot).keys():
        raise ValueError("O preset contém parâmetros indisponíveis para este Expert.")
    if methods is not None:
        problems = operational_methods.validate(robot, methods, {**{i.name: str(i.default) for i in robot.inputs},
                                                                 **values})
        if methods.get("filters", {}).get("entry_calendar") != (calendar is not None):
            problems.append("Ative o filtro de calendário na aba Calendário de entradas ou desmarque o filtro.")
        if problems:
            raise ValueError(" ".join(problems))
        values = operational_methods.apply(robot, methods, values)
    payload = dict(values)
    if calendar is not None:
        payload[CALENDAR] = calendar.to_dict()
    if methods is not None:
        selection = {key: methods[key] for key in ("version", "entry", "exits", "filters")}
        payload[operational_methods.KEY] = dict(selection, revision=operational_methods.revision(
            selection, values, payload.get(CALENDAR)))
    with db.engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS {_TABLE} (robot_key TEXT NOT NULL, name TEXT NOT NULL, "
                          "normalized_name TEXT NOT NULL, config_json TEXT NOT NULL, PRIMARY KEY (robot_key, normalized_name))"))
        if conn.execute(text(f"INSERT INTO {_TABLE} (robot_key, name, normalized_name, config_json) "
                             "VALUES (:robot,:name,:normalized,:config) ON CONFLICT DO NOTHING"),
                        dict(robot=robot.key, name=name, normalized=name.casefold(),
                             config=json.dumps(payload, ensure_ascii=False))).rowcount != 1:
            raise ValueError("Já existe um preset com esse nome para este Expert.")
    return name, payload
