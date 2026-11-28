"""Diálogo do botão "Iniciar Backtest": escolhe os robôs que serão testados nas séries marcadas da base."""
import tkinter as tk
from tkinter import ttk

from mt5_extracao import resample, timeframes
from mt5_extracao.robots import catalog


class BacktestDialog:
    """
    Lista os robôs e as estratégias do catálogo com uma caixa de seleção cada. `on_run(robôs)` é chamado ao
    confirmar. `series` são os itens do inventário (ativo x timeframe) marcados em "Minha base".
    """

    def __init__(self, ui, series, robots, on_run, *, inventory=None):
        self.ui, self.series, self.robots, self.on_run = ui, list(series), list(robots), on_run
        self.inventory = inventory
        self.vars = {}           # chave do robô -> BooleanVar
        self.window = tk.Toplevel(ui.root)
        self.window.title("Iniciar backtest")
        self.window.geometry("580x570" if inventory is not None else "560x520")
        self.window.minsize(460, 380)
        self.window.transient(ui.root)

        outer = ttk.Frame(self.window, padding=14)
        outer.pack(fill=tk.BOTH, expand=True)
        symbols = list(dict.fromkeys(item["symbol"] for item in self.series))
        ttk.Label(outer, text=f"{len(self.series)} série(s) marcada(s): " + ", ".join(symbols[:6]) +
                  ("..." if len(symbols) > 6 else ""), style="Page.Muted.TLabel", wraplength=520,
                  justify=tk.LEFT).pack(anchor="w")
        ttk.Label(outer, text="Escolha os robôs e as estratégias.",
                  style="Page.Muted.TLabel", wraplength=520, justify=tk.LEFT).pack(anchor="w", pady=(2, 8))
        self.all_timeframes = tk.BooleanVar(value=False)
        self.extra_timeframes = tk.StringVar()
        if inventory is not None:
            self.all_timeframes_button = ttk.Checkbutton(outer, text="Todos os timeframes disponíveis e deriváveis",
                                                        variable=self.all_timeframes, command=self._update)
            self.all_timeframes_button.pack(anchor="w", pady=(0, 4))
            extra = ttk.Frame(outer)
            extra.pack(fill=tk.X, pady=(0, 8))
            ttk.Label(extra, text="Timeframes adicionais (ex.: M70, M75)").pack(side=tk.LEFT)
            self.extra_entry = ttk.Entry(extra, textvariable=self.extra_timeframes, width=22)
            self.extra_entry.pack(side=tk.LEFT, padx=(8, 0))
            self.extra_timeframes.trace_add("write", lambda *_: self._update())

        quick = ttk.Frame(outer)
        quick.pack(fill=tk.X, pady=(0, 6))
        ttk.Button(quick, text="Selecionar todos os robôs", command=lambda: self.set_all(True)).pack(side=tk.LEFT)
        ttk.Button(quick, text="Limpar seleção", command=lambda: self.set_all(False)).pack(side=tk.LEFT, padx=(8, 0))

        bottom = ttk.Frame(outer)
        bottom.pack(fill=tk.X, side=tk.BOTTOM, pady=(10, 0))
        self.run_button = ttk.Button(bottom, style="Accent.TButton", command=self.confirm)
        self.run_button.pack(side=tk.RIGHT)
        ttk.Button(bottom, text="Cancelar", command=self.window.destroy).pack(side=tk.RIGHT, padx=(0, 8))
        self.note = ttk.Label(outer, text="", style="Page.Muted.TLabel", wraplength=520, justify=tk.LEFT)
        self.note.pack(side=tk.BOTTOM, anchor="w", pady=(8, 0))

        box = ttk.Frame(outer, style="Card.TFrame", padding=8)
        box.pack(fill=tk.BOTH, expand=True)
        canvas = tk.Canvas(box, highlightthickness=0, borderwidth=0, background=ui.theme.colors["surface"])
        bar = ttk.Scrollbar(box, orient="vertical", command=canvas.yview)
        canvas.configure(yscrollcommand=bar.set)
        bar.pack(side=tk.RIGHT, fill=tk.Y)
        canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)
        inner = ttk.Frame(canvas, style="Surface.TFrame")
        window = canvas.create_window(0, 0, window=inner, anchor="nw")
        inner.bind("<Configure>", lambda e: canvas.configure(scrollregion=canvas.bbox("all")))
        canvas.bind("<Configure>", lambda e: canvas.itemconfigure(window, width=e.width))
        if not self.robots:
            ttk.Label(inner, text="Nenhum robô no catálogo. Importe um na aba Robôs.", style="Muted.TLabel").pack(
                anchor="w", padx=4, pady=8)
        for robot in self.robots:
            var = tk.BooleanVar(value=False)
            self.vars[robot.key] = var
            ttk.Checkbutton(inner, text=f"{robot.name}  ({robot.kind_label})", variable=var, style="Surface.TCheckbutton",
                            command=self._update).pack(anchor="w", padx=4, pady=1)
        self._update()

    def set_all(self, value):
        for var in self.vars.values():
            var.set(value)
        self._update()

    def chosen(self):
        return [robot for robot in self.robots if self.vars[robot.key].get()]

    @staticmethod
    def pairs(robots, series):
        return [(robot, item) for item in series for robot in robots
                if robot.kind != catalog.MQL5 or timeframes.parse(item["timeframe"]) is not None]

    def scoped_series(self):
        if not self.all_timeframes.get():
            return self.series
        names = [name.strip() for name in self.extra_timeframes.get().split(",") if name.strip()]
        extra = [timeframes.parse_local(name) for name in names]
        if any(tf is None for tf in extra):
            raise ValueError("Informe timeframes válidos, como M70 ou H5, separados por vírgula.")
        series = resample.backtest_series(self.series, self.inventory, extra)
        available = {timeframes.parse_local(item["timeframe"]) for item in series}
        if any(tf not in available for tf in extra):
            raise ValueError("Não há base compatível para " + ", ".join(tf.name for tf in extra if tf not in available) + ".")
        return series

    def _update(self):
        robots = self.chosen()
        expanded = self.all_timeframes.get()
        if self.inventory is not None:
            self.extra_entry.state(["!disabled" if expanded else "disabled"])
        try:
            series = self.scoped_series()
        except ValueError as error:
            self.note.config(text=str(error))
            self.run_button.state(["disabled"])
            return
        total = len(self.pairs(robots, series))
        self.run_button.config(text=f"Executar {total} Backtest(s)" if total else "Executar Backtests")
        self.run_button.state(["!disabled"] if total else ["disabled"])
        mql5 = sum(r.kind == catalog.MQL5 for r in robots)
        note = f"{len(series)} série(s) · {len(robots)} robô(s)."
        if expanded:
            note += " A grade vai de minuto em minuto até H1 e de hora em hora até D1. Timeframes sintéticos rodam em Python."
        if mql5:
            note += " Robôs MQL5 usam os períodos nativos e o histórico do Strategy Tester."
        self.note.config(text=note)

    def confirm(self):
        robots = self.chosen()
        if robots and not self.run_button.instate(["disabled"]):
            series = self.scoped_series()
            expanded = self.all_timeframes.get()
            self.window.destroy()
            if self.inventory is not None:
                self.on_run(robots, series, expanded)
            else:
                self.on_run(robots)
