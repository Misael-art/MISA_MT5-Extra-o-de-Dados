"""Diálogo do botão "Iniciar Backtest": escolhe os robôs que serão testados nas séries marcadas da base."""
import tkinter as tk
from tkinter import filedialog, ttk

from mt5_extracao import resample, timeframes
from mt5_extracao.robots import catalog


class BacktestDialog:
    """
    Lista os robôs e as estratégias do catálogo com uma caixa de seleção cada. `on_run(robôs)` é chamado ao
    confirmar. `series` são os itens do inventário (ativo x timeframe) marcados em "Minha base".
    """

    def __init__(self, ui, series, robots, on_run, *, inventory=None, checked=None, on_history=None,
                 robot_keys=(), timeframe=None):
        """`robot_keys` já vêm marcados; com as séries de um só ativo, cada timeframe gravado vira uma caixa
        (todas marcadas, ou só `timeframe` quando o backtest parte de uma coluna de timeframe)."""
        self.ui, self.series, self.robots, self.on_run = ui, list(series), list(robots), on_run
        self.inventory = inventory
        self.campaign = checked is not None
        self.checked = checked or []
        self.preparing = False
        self.vars = {}           # chave do robô -> BooleanVar
        self.window = tk.Toplevel(ui.root)
        self.window.title("Preparar campanha" if self.campaign else "Iniciar backtest")
        self.window.geometry("620x660" if self.campaign else "580x570" if inventory is not None else "560x520")
        self.window.minsize(460, 380)
        self.window.transient(ui.root)

        outer = ttk.Frame(self.window, padding=14)
        outer.pack(fill=tk.BOTH, expand=True)
        self.scope_note = ttk.Label(outer, style="Page.Muted.TLabel", wraplength=520, justify=tk.LEFT)
        self.scope_note.pack(anchor="w")
        ttk.Label(outer, text="Escolha os robôs e as estratégias.",
                  style="Page.Muted.TLabel", wraplength=520, justify=tk.LEFT).pack(anchor="w", pady=(2, 8))
        self.all_assets = tk.BooleanVar(value=True)
        if self.campaign:
            ttk.Checkbutton(outer, text="Todos os ativos da base", variable=self.all_assets,
                            command=self._update).pack(anchor="w", pady=(0, 4))
        self.same_native_window = tk.BooleanVar(value=self.campaign)
        if self.campaign:
            ttk.Checkbutton(outer, text="Mesma janela para os testes nativos", variable=self.same_native_window
                            ).pack(anchor="w", pady=(0, 4))
        self.operational_matrix = tk.BooleanVar(value=False)
        self.campaign_plan = tk.StringVar()
        if self.campaign:
            ttk.Checkbutton(outer, text="Campanha operacional com controle e variantes",
                            variable=self.operational_matrix, command=self._update).pack(anchor="w", pady=(0, 4))
            plan = ttk.Frame(outer)
            plan.pack(fill=tk.X, pady=(0, 4))
            self.plan_entry = ttk.Entry(plan, textvariable=self.campaign_plan)
            self.plan_entry.pack(side=tk.LEFT, fill=tk.X, expand=True)
            self.plan_button = ttk.Button(plan, text="Escolher plano JSON…", command=self._choose_campaign_plan)
            self.plan_button.pack(side=tk.LEFT, padx=(6, 0))
        self.all_timeframes = tk.BooleanVar(value=self.campaign)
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
        self.timeframe_vars = {}
        symbols = {item["symbol"] for item in self.series}
        if not self.campaign and len(symbols) == 1 and self.series:
            # Backtest a partir de um ativo: escolha direta dos timeframes gravados dele.
            grid = ttk.Frame(outer)
            grid.pack(fill=tk.X, pady=(0, 8))
            ttk.Label(grid, text=f"Timeframes de {next(iter(symbols))}").grid(row=0, column=0, columnspan=8, sticky="w")
            ordered = sorted(self.series, key=lambda item: (timeframes.parse_local(item["timeframe"]) or
                                                            timeframes.parse_local("D1")).minutes)
            for index, item in enumerate(ordered):
                name = item["timeframe"]
                parsed = timeframes.parse_local(name)
                label = parsed.name if parsed else name
                var = tk.BooleanVar(value=timeframe in (None, name, label))
                self.timeframe_vars[name] = var
                ttk.Checkbutton(grid, text=label, variable=var, command=self._update).grid(
                    row=1 + index // 8, column=index % 8, sticky="w", padx=(0, 10))
            recorded = {timeframes.parse_local(item["timeframe"]) for item in self.series}
            wanted = timeframes.parse_local(timeframe) if timeframe else None
            if wanted is not None and wanted not in recorded:
                # O timeframe clicado não está gravado (ex.: M12 montado de M1): entra como adicional.
                self.preparing = True          # a janela ainda está sendo montada: sem _update agora
                self.extra_timeframes.set(wanted.name)
                self.preparing = False

        quick = ttk.Frame(outer)
        quick.pack(fill=tk.X, pady=(0, 6))
        ttk.Button(quick, text="Selecionar todos os robôs", command=lambda: self.set_all(True)).pack(side=tk.LEFT)
        ttk.Button(quick, text="Limpar seleção", command=lambda: self.set_all(False)).pack(side=tk.LEFT, padx=(8, 0))

        bottom = ttk.Frame(outer)
        bottom.pack(fill=tk.X, side=tk.BOTTOM, pady=(10, 0))
        self.run_button = ttk.Button(bottom, style="Accent.TButton", command=self.confirm)
        self.run_button.pack(side=tk.RIGHT)
        ttk.Button(bottom, text="Cancelar", command=self.window.destroy).pack(side=tk.RIGHT, padx=(0, 8))
        if on_history is not None:
            ttk.Button(bottom, text="Campanhas salvas…", command=on_history).pack(side=tk.LEFT)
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
            eligible = catalog.batch_eligible(robot.key)
            var = tk.BooleanVar(value=(self.campaign or robot.key in robot_keys) and eligible)
            self.vars[robot.key] = var
            label = f"{robot.name}  ({robot.kind_label})" + ("" if eligible else " · Operação manual")
            ttk.Checkbutton(inner, text=label, variable=var, style="Surface.TCheckbutton", command=self._update,
                            state="normal" if eligible else "disabled").pack(anchor="w", padx=4, pady=1)
        self._update()

    def set_all(self, value):
        for key, var in self.vars.items():
            var.set(value and catalog.batch_eligible(key))
        self._update()

    def chosen(self):
        return [robot for robot in self.robots if catalog.batch_eligible(robot.key) and self.vars[robot.key].get()]

    @staticmethod
    def pairs(robots, series, *, include_incompatible=False):
        return [(robot, item) for item in series for robot in robots
                if catalog.batch_eligible(robot.key) and
                (include_incompatible or robot.kind != catalog.MQL5 or timeframes.parse(item["timeframe"]) is not None)]

    def scoped_series(self):
        selected = [item for item in self.series
                    if item["timeframe"] not in self.timeframe_vars or self.timeframe_vars[item["timeframe"]].get()]
        if not self.all_assets.get():
            symbols = {item["symbol"] for item in self.checked}
            selected = [item for item in self.series if item["symbol"] in symbols]
        if not self.all_timeframes.get() and not self.timeframe_vars:
            return selected
        names = [name.strip() for name in self.extra_timeframes.get().split(",") if name.strip()]
        extra = [timeframes.parse_local(name) for name in names]
        if any(tf is None for tf in extra):
            raise ValueError("Informe timeframes válidos, como M70 ou H5, separados por vírgula.")
        if not self.all_timeframes.get():
            if not extra:
                return selected
            # Backtest a partir de um ativo: os timeframes marcados mais os adicionais, montados das séries gravadas.
            chosen = {timeframes.parse_local(item["timeframe"]) for item in selected}
            series = [item for item in resample.backtest_series(self.series, self.inventory, extra)
                      if timeframes.parse_local(item["timeframe"]) in set(extra) - chosen]
            missing = [tf.name for tf in extra if tf not in chosen and
                       tf not in {timeframes.parse_local(item["timeframe"]) for item in series}]
            if missing:
                raise ValueError("Não há base compatível para " + ", ".join(missing) + ".")
            return selected + series
        series = resample.backtest_series(selected, self.inventory, extra)
        available = {timeframes.parse_local(item["timeframe"]) for item in series}
        if any(tf not in available for tf in extra):
            raise ValueError("Não há base compatível para " + ", ".join(tf.name for tf in extra if tf not in available) + ".")
        return series

    def _choose_campaign_plan(self):
        path = filedialog.askopenfilename(parent=self.window, filetypes=[("Plano de campanha", "*.json")])
        if path:
            self.campaign_plan.set(path)

    def _update(self):
        if self.preparing:
            return
        selected = self.series if self.all_assets.get() else self.checked
        symbols = list(dict.fromkeys(item["symbol"] for item in selected))
        scope = f"{len(symbols)} ativo(s) da base" if self.campaign else f"{len(selected)} série(s) marcada(s)"
        self.scope_note.configure(text=scope + " · " + ", ".join(symbols[:6]) + ("…" if len(symbols) > 6 else ""))
        robots = self.chosen()
        expanded = self.all_timeframes.get()
        if self.inventory is not None:
            self.extra_entry.state(["!disabled" if expanded or self.timeframe_vars else "disabled"])
        if self.campaign:
            state = ["!disabled"] if self.operational_matrix.get() else ["disabled"]
            self.plan_entry.state(state)
            self.plan_button.state(state)
        try:
            series = self.scoped_series()
        except ValueError as error:
            self.note.config(text=str(error))
            self.run_button.state(["disabled"])
            return
        total = (len(robots) * len(series) if self.campaign else len(self.pairs(robots, series)))
        self.run_button.config(text="Ver prévia de elegibilidade" if self.campaign else
                               (f"Executar {total} Backtest(s)" if total else "Executar Backtests"))
        self.run_button.state(["!disabled"] if total else ["disabled"])
        mql5 = sum(r.kind == catalog.MQL5 for r in robots)
        note = f"{len(series)} série(s) · {len(robots)} robô(s)."
        if self.campaign and not symbols:
            note = "Marque ativos em Minha base e reabra a campanha ou selecione Todos os ativos da base."
        elif self.campaign and self.operational_matrix.get():
            note += " Sem plano JSON, a prévia inclui apenas o controle de cada Expert, com teto de 100 tentativas."
        elif self.campaign:
            note += " A campanha usa os parâmetros padrão do código."
        if expanded:
            note += " A grade vai de minuto em minuto até H1 e de hora em hora até D1. Timeframes sintéticos rodam em Python."
        if mql5:
            note += " Robôs MQL5 usam os períodos nativos e o histórico do Strategy Tester."
        self.note.config(text=note)

    def set_preparing(self, value):
        self.preparing = value
        if value:
            self.run_button.state(["disabled"])
            self.note.configure(text="Conferindo cobertura e congelando a revisão dos dados…")
        else:
            self._update()

    def confirm(self):
        robots = self.chosen()
        if robots and not self.run_button.instate(["disabled"]):
            series = self.scoped_series()
            expanded = self.all_timeframes.get()
            if self.campaign:
                self.on_run(robots, series, expanded)
                return
            self.window.destroy()
            if self.inventory is not None:
                self.on_run(robots, series, expanded)
            else:
                self.on_run(robots)
