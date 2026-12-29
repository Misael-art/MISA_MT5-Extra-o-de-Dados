"""Contrato de métodos do diagnóstico Ultra. Nunca autoriza o terminal interativo."""
from copy import deepcopy
from decimal import Decimal

from . import BaseAdapter, base_composition
from .ultra_gradients import require

CONTRACT = "mt5x-ultra-gradient-operations/1"
# IDs imutáveis no arquivo de diagnóstico, no código gerado e na auditoria.
SLOTS = {
    "entry": ("market_next_open", "limit", "stop", "stop_limit"),
    "profit_exit": ("strategy_default", "fixed_points", "fixed_r", "planned_r_v1", "postfill_r_v1",
                    "dynamic_atr_v1", "signal_exit", "time_exit", "session_exit"),
    "protection": ("strategy_default", "fixed_points", "stepped_points_v1", "managed_v1",
                   "break_even", "signal_guard", "trailing_points", "trailing_atr", "trailing_barras"),
    "partial_exit_plan": ("strategy_default", "disabled", "fixed_r", "staged_fraction", "staged_lots"),
}


def extract(data):
    """Só transportar as quatro famílias implementadas. Filtros e capital têm outra competência."""
    adapter = BaseAdapter(data)
    adapter.rules()
    for name, modes in SLOTS.items():
        module = data[name]
        require(module["mode"] in modes, "Método sem implementação no Tester DEMO.")
        for key, value in module["params"].items():
            if type(value) is bool:
                continue
            n = Decimal(str(value))
            require(n.is_finite() and 0 <= n <= 1000000 and n.as_tuple().exponent >= -8,
                    "No Tester use parâmetros de 0 a 1.000.000 com até oito decimais.")
            if key.endswith("_points"):
                require(n == int(n), "O diagnóstico requer pontos inteiros no par de moedas.")
            if (key.startswith("trigger") and key.endswith("_r") or key.startswith("quantity") and module["mode"] != "staged_lots"
                    or key == "fraction"):
                require(n <= 1000 and n * 1000000 == int(n * 1000000),
                        "Gatilhos e frações do diagnóstico exigem até seis decimais e limite de 1.000.")
    require(data["protection"]["params"].get("period",0)<=1500,
            "O Tester compartilha até 1.500 barras fechadas por participante.")
    require(not data["protection"]["params"].get("exit_on_session_end"),
            "A sessão personalizada ainda exige filtro nativo. Use a saída de fim de dia sem janela.")
    return dict(schema=CONTRACT, **{k:deepcopy(data[k]) for k in SLOTS})


def check(base, plan, risk_bp, operations):
    """Validar de novo no empacotamento, inclusive quando o preset veio de um recibo."""
    require(type(operations) is dict and set(operations) == {"schema", *SLOTS} and
            operations["schema"] == CONTRACT, "Versão ou campos de métodos nativos inválidos.")
    data = base_composition(base["strategy"], symbol=base["symbol"], timeframe=base["timeframe"],
                            risk_fraction=risk_bp/10000, params=base["parameters"], gradient=plan).to_dict()
    data.update({k:deepcopy(operations[k]) for k in SLOTS})
    return extract(data)
