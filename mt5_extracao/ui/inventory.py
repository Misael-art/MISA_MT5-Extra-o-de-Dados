"""
Aba "Minha base": séries e backtests gravados, organizados por ativo.
"""
import logging
import tkinter as tk
from tkinter import messagebox, simpledialog, ttk

from mt5_extracao import asset_table, timeframes
from mt5_extracao.asset_table import COL_FAVORITE, COL_SELECTED, COLUMNS
from mt5_extracao.robots import budget, campaign, catalog, runner
from mt5_extracao.ui.components import FilterBar, ScrollableContent, configure_result_tags
from mt5_extracao.ui.backtest_dialog import BacktestDialog
from mt5_extracao.ui.campaign import CampaignPreview, RUNNABLE
from mt5_extracao.ui.journey import AssetJourney
from mt5_extracao.ui.visual_tokens import SPACING, result_attention_role
from mt5_extracao.ui.theme import Tooltip, card, fmt_int, fmt_num, scrolled_tree

log = logging.getLogger(__name__)

EXPORT_FORMATS = (("CSV", "csv"), ("Excel", "excel"), ("Parquet", "parquet"), ("DuckDB", "duckdb"))
TICKS = "Ticks gravados"
BASE_COLUMNS = (*COLUMNS[:2], COL_SELECTED, TICKS, *COLUMNS[2:-1])
WIDTHS = (34, 95, 70, 104, 88, 115, 170, 78, 165)
ANCHORS = ("center", "w", "center", "e", "e", "e", "w", "w", "w")
JOURNEY_PAD = 10


class InventoryPanel:
    def __init__(self, parent, ui):
        self.ui = ui
        self.rows = {}        # ativo -> série de referência
        self.series_by_symbol = {}
        self.checked = set()
        self.expanded_experts = set()
        self.expert_columns = {}
        self.runner = None
        self.campaign_scope = self.campaign_preview = None
        self._sort = (None, False)
        self._inventory = []
        self.frame = ttk.Frame(parent, padding=12)

        body = card(self.frame, "Minha base de dados", "séries gravadas · confira qualidade e cobertura antes do estudo")
        body.master.pack(fill=tk.BOTH, expand=True)
        self.journey_view = ScrollableContent(body, ui.theme)
        # A altura mínima da barra nativa do Windows não pode ampliar o bloco
        # depois que a tabela já reservou o espaço das linhas acessíveis.
        self.journey_view.grid_propagate(False)
        self.journey_view.configure(height=1)
        self.journey_view.pack(fill=tk.X, pady=(0, JOURNEY_PAD))
        self.journey = AssetJourney(self.journey_view.content, self)
        self.journey.frame.pack(fill=tk.X)
        self.summary = ttk.Label(self.journey_view.content, text="Lendo a base...", style="Muted.TLabel")
        self.summary.pack(anchor="w", pady=(0, 8), before=self.journey.frame)
        Tooltip(self.summary, "Ticks gravados: registros da extração de ticks. "
                              "Volume: média diária dos últimos 30 dias de dados da base (volume real quando a "
                              "corretora informa, senão o de ticks). Robô Lucrativo: maior retorno entre os robôs "
                              "cujo backtest mais recente nesta série deu lucro; lucro em um teste não é aprovação. "
                              "Status da Base: pela data da última barra gravada; não certifica integridade ou cobertura. "
                              "Selecione uma série e use Analisar > Qualidade dos dados.", ui.theme)

        quick = FilterBar(self.journey_view.content, padding=6)
        quick.pack(fill=tk.X, pady=(0, 8), before=self.summary)
        ttk.Button(quick, text=ui.theme.glyphs("☑ Selecionar Todos"), command=self.check_all).pack(side=tk.LEFT)
        ttk.Button(quick, text=ui.theme.glyphs("☐ Deselecionar Todos"), command=self.uncheck_all).pack(
            side=tk.LEFT, padx=(8, 0))
        self.count_label = ttk.Label(quick, text="", style="Muted.TLabel")
        self.count_label.pack(side=tk.LEFT, padx=(12, 0))
        self.campaign_button = ttk.Button(quick, text="Preparar campanha", style="Accent.TButton",
                                          command=self.open_campaign)
        self.campaign_button.pack(side=tk.RIGHT)
        experts = ttk.Menubutton(quick, text="Ir ao robô ▾")
        self.expert_menu = tk.Menu(experts, tearoff=0)
        ui.theme.style_menu(self.expert_menu)
        experts["menu"] = self.expert_menu
        experts.pack(side=tk.RIGHT, padx=(0, 8))

        actions = FilterBar(self.journey_view.content, padding=6)
        actions.pack(fill=tk.X, pady=(0, 8), before=self.summary)
        self.backtest_button = ttk.Button(actions, text="Iniciar Backtest", style="Accent.TButton",
                                          command=self.start_backtest)
        self.backtest_button.pack(side=tk.LEFT)
        Tooltip(self.backtest_button, "Marque os ativos na coluna Seleção e escolha os robôs. "
                                      "O diálogo usa as séries gravadas dos ativos marcados.",
                ui.theme)
        self.analyze_button = ttk.Button(actions, text="Analisar", command=self.analyze)
        self.analyze_button.pack(side=tk.LEFT, padx=(8, 0))
        self.dashboard_button = ttk.Button(actions, text="Dashboard do ativo", command=self.open_dashboard)
        self.dashboard_button.pack(side=tk.LEFT, padx=(8, 0))
        self.series_choice = ttk.Combobox(actions, width=8, state="readonly")
        self.series_choice.pack(side=tk.LEFT, padx=(8, 0))
        Tooltip(self.series_choice, "Timeframe usado por Analisar e Exportar.", ui.theme)
        self.select_button = ttk.Button(actions, text="Adicionar à seleção", command=self.add_to_selection)
        self.select_button.pack(side=tk.LEFT, padx=(8, 0))
        Tooltip(self.select_button, "Coloca o ativo na seleção da aba Ativos, para atualizar ou extrair mais dados.",
                ui.theme)
        self.benchmark_button = ttk.Button(actions, text="Benchmark...", command=self.edit_benchmark)
        self.benchmark_button.pack(side=tk.LEFT, padx=(8, 0))
        Tooltip(self.benchmark_button, "Vincula ao ativo o índice de referência (ex.: IBOV para ações da B3). "
                                       "Deixe em branco para desvincular.", ui.theme)
        self.export_button = ttk.Menubutton(actions, text="Exportar ▾", style="TButton")
        menu = tk.Menu(self.export_button, tearoff=0)
        ui.theme.style_menu(menu)
        for label, fmt in EXPORT_FORMATS:
            menu.add_command(label=label, command=lambda f=fmt: self.export(f))
        self.export_button["menu"] = menu
        self.export_button.pack(side=tk.LEFT, padx=(8, 0))
        ttk.Button(actions, text="Atualizar lista", command=ui.refresh_inventory).pack(side=tk.RIGHT)

        # Andamento da bateria de backtests (aparece só enquanto ela roda)
        self.progress_frame = ttk.Frame(body, style="Surface.TFrame")
        self.progress_var = tk.DoubleVar(value=0)
        self.cancel_button = ttk.Button(self.progress_frame, text="Cancelar", command=self.cancel_backtest)
        self.cancel_button.pack(side=tk.RIGHT, padx=(8, 0))
        ttk.Progressbar(self.progress_frame, variable=self.progress_var, mode="determinate").pack(
            fill=tk.X, pady=(0, 4))
        self.progress_label = ttk.Label(self.progress_frame, text="", style="Muted.TLabel")
        self.progress_label.pack(anchor="w")

        self.result_legend = ttk.Label(
            self.journey_view.content, text="Retorno histórico: azul suave = positivo · discreto = negativo · 0,0% = zero · N/A = indisponível. Não indica aprovação.",
            style="Muted.TLabel", wraplength=1000)
        self.result_legend.pack(fill=tk.X, pady=(0, 8), before=self.journey.frame)
        self.result_legend.bind("<Configure>", lambda event: self.result_legend.configure(wraplength=max(180, event.width)))
        self.tree_frame, self.tree = scrolled_tree(body, BASE_COLUMNS, WIDTHS, ANCHORS, height=14, xscroll=True)
        self.tree.column(COL_FAVORITE, stretch=False)
        self.tree.column(asset_table.COL_PROFIT, anchor="e")
        self._apply_attention_theme()
        ui.theme.on_change(self._apply_attention_theme)
        self.tree.heading(COL_FAVORITE, text=ui.theme.glyphs(COL_FAVORITE))
        self.tree_frame.pack(fill=tk.BOTH, expand=True)
        for col in BASE_COLUMNS:
            self.tree.heading(col, command=lambda c=col: self.sort_by(c))
        self.tree.bind("<Button-1>", self._clicked)
        self.tree.bind("<Double-Button-1>", self._double_clicked)
        self.tree.bind("<space>", lambda e: self.toggle_checked(self.tree.selection()))
        self.tree.bind("<<TreeviewSelect>>", self._choose_series)
        # As duas barras podem ser maiores que toda a área útil a 144 dpi.
        # Mantém os controles no início do painel rolável e o progresso fixo.
        self._fixed_blocks = ((self.progress_frame, 10),)
        self._bars = (quick, actions)
        self._columns = {}
        for bar in self._bars:
            for child in bar.pack_slaves():
                child.bind("<FocusIn>", self._reveal_control, add="+")
            bar.bind("<Configure>", self._fit_journey, add="+")
        body.bind("<Configure>", self._fit_journey, add="+")
        body.bind("<Map>", self._fit_journey, add="+")
        self.journey_view.content.bind("<Configure>", self._fit_journey, add="+")
        for block, _padding in self._fixed_blocks:
            block.bind("<Configure>", self._fit_journey, add="+")
        self._update_buttons()

    def _reveal_control(self, event):
        view = self.journey_view
        canvas = view.canvas
        top = event.widget.winfo_rooty() - view.content.winfo_rooty()
        bottom = top + event.widget.winfo_height()
        visible = max(1, canvas.winfo_height() - 2 * int(canvas.cget("highlightthickness")))
        offset = canvas.canvasy(0)
        if top < offset or bottom > offset + visible:
            canvas.yview_moveto(max(0, top - 2) / max(1, view.content.winfo_height()))

    def _layout_controls(self, bar):
        width = bar.winfo_width() - 12
        if width <= 0:
            return
        controls = bar.winfo_children()
        widths = [child.winfo_reqwidth() + 8 for child in controls]
        # A largura de cada coluna é a maior entre as linhas que a usam.
        columns = len(controls)
        while columns > 1 and sum(max(widths[i::columns]) for i in range(columns)) > width:
            columns -= 1
        if self._columns.get(bar) == columns:
            return
        self._columns[bar] = columns
        for child in bar.pack_slaves():
            child.pack_forget()
        for index, child in enumerate(controls):
            row, col = divmod(index, columns)
            child.grid(row=row, column=col, sticky="w", padx=(0, 8), pady=2)

    def _fit_journey(self, _event=None):
        view = self.journey_view
        available = view.master.winfo_height()
        for bar in self._bars:
            self._layout_controls(bar)
        occupied = JOURNEY_PAD
        occupied += sum(block.winfo_reqheight() + padding for block, padding in self._fixed_blocks
                        if block.winfo_manager())
        row_height = int(ttk.Style(self.tree).lookup(self.tree.cget("style") or "Treeview", "rowheight")
                         or self.ui.theme.font.metrics("linespace"))
        headings = max(row_height, self.tree_frame.winfo_reqheight() - row_height * int(self.tree.cget("height")))
        # Preserva duas linhas se também couber um controle da jornada.
        # Em janela compacta conserva pelo menos uma linha inteira clicável.
        usable = available - occupied - headings
        rows = 2 if usable >= 3 * row_height else 1
        controls = sum(bar.winfo_reqheight() + 8 for bar in self._bars)
        limit = max(1, min(controls + available // 3, usable - rows * row_height))
        height = min(view.content.winfo_reqheight() + 2 * int(view.canvas.cget("highlightthickness")), limit)
        if view.winfo_pixels(view.cget("height")) != height:
            view.configure(height=height)

    # --- tabela -----------------------------------------------------------------------

    def _apply_attention_theme(self):
        configure_result_tags(self.tree, self.ui.theme)
        # O destaque de retorno não pode cortar a informação independente de qualidade.
        status_width = max(self.ui.theme.font.measure(self.ui.theme.glyphs(asset_table.fmt_status(state)))
                           for state in (None, False, True)) + 2 * SPACING["sm"]
        self.tree.column(asset_table.COL_STATUS, minwidth=status_width)

    def sort_by(self, column):
        self._sort = (column, not self._sort[1] if self._sort[0] == column else False)
        self.show(self._inventory)

    def show(self, inventory):
        fresh = inventory is not self._inventory   # ordenar ou expandir colunas reaproveita a mesma lista
        self._inventory = list(inventory)
        ui = self.ui
        self.series_by_symbol = {}
        for item in self._inventory:
            self.series_by_symbol.setdefault(item["symbol"], []).append(item)
        for series in self.series_by_symbol.values():
            series.sort(key=lambda item: getattr(timeframes.parse_local(item["timeframe"]), "minutes", float("inf")))
        self.checked &= self.series_by_symbol.keys()
        frame = asset_table.sort_rows(asset_table.build_rows(
            ((symbol, symbol, series) for symbol, series in self.series_by_symbol.items()),
            ui.favorite_symbols, ui.volumes, ui.profit_cells, ui.benchmarks, self.checked), *self._sort)
        ticks = ui.inventory_ticks
        if self._sort[0] == TICKS:
            frame = frame.assign(ticks=frame["symbol"].map(ticks)).sort_values(
                ["favorite", "ticks"], ascending=[False, self._sort[1]], na_position="last", kind="stable")
        selection = self.tree.selection()
        horizontal, vertical = self.tree.xview()[0], self.tree.yview()[0]
        self.tree.delete(*self.tree.get_children())
        self._configure_experts()
        self.rows = {}
        for row in frame.itertuples():
            base = dict(zip(COLUMNS, ui.cell_texts(row), strict=True))
            base[TICKS] = fmt_int(ticks[row.symbol]) if row.symbol in ticks else "—"
            self.tree.insert("", tk.END, iid=row.key, values=[base[col] for col in BASE_COLUMNS],
                             tags=(f"result.{result_attention_role(row.profit)}",))
            self.rows[row.key] = self.series_by_symbol[row.key][0]
            self._update_expert_cells(row.symbol)
        if selection and selection[0] in self.rows:
            self.tree.selection_set(selection[0])
        self.journey.show(self.journey_symbol(), reload=fresh)
        self.tree.xview_moveto(horizontal)
        self.tree.yview_moveto(vertical)
        if inventory:
            symbols = len({item["symbol"] for item in inventory})
            self.summary.config(text=f"{symbols} ativo(s) · {len(inventory)} série(s) · "
                                     f"{fmt_int(sum(item['rows'] for item in inventory))} barras. Clique no "
                                     "cabeçalho do robô (+) para ver seus timeframes e resultados mais recentes.")
        else:
            self.summary.config(text="A base ainda está vazia. Na aba Ativos, escolha um ativo e clique em "
                                     "\"Extrair histórico\".")
        self._choose_series()

    @staticmethod
    def _timeframe(item):
        value = timeframes.parse_local(item["timeframe"])
        return value.name if value else item["timeframe"]

    def journey_symbol(self):
        """Ativo da jornada: o selecionado na tabela ou, sem seleção, o primeiro da lista."""
        return next(iter(self.tree.selection()), None) or next(iter(self.tree.get_children()), None)

    def _choose_series(self, _event=None):
        symbol = next(iter(self.tree.selection()), None)
        self.journey.show(self.journey_symbol())
        periods = [self._timeframe(item) for item in self.series_by_symbol.get(symbol, ())]
        current = self.series_choice.get()
        self.series_choice.configure(values=periods, state="readonly" if periods else "disabled")
        self.series_choice.set(current if current in periods else next(iter(periods), ""))
        self._update_buttons()

    def _configure_experts(self):
        names = {robot.key: robot.name for robot in self.ui.robots_panel.robots}
        periods = {}
        for robot_runs in self.ui.inventory_runs.values():
            for key, runs in robot_runs.items():
                names.setdefault(key, key.split(":", 1)[-1])
                periods.setdefault(key, set()).update(runs)
        self.expert_columns = {
            key: sorted(periods.get(key, ()), key=lambda tf: timeframes.parse_local(tf).minutes)
            for key in sorted(names, key=lambda key: (names[key].casefold(), key))}
        columns = [*BASE_COLUMNS]
        visible = columns.copy()
        for key, periods in self.expert_columns.items():
            columns.extend([key, *(f"{key}/{tf}" for tf in periods)])
            visible.append(key)
            if key in self.expanded_experts:
                visible.extend(f"{key}/{tf}" for tf in periods)
        self.tree.configure(displaycolumns="#all", columns=columns)
        self.expert_menu.delete(0, tk.END)
        for col, width, anchor in zip(BASE_COLUMNS, WIDTHS, ANCHORS, strict=True):
            self.tree.column(col, width=width, anchor=anchor, stretch=False)
            self.tree.heading(col, text=self.ui.theme.glyphs(col), anchor=anchor, command=lambda c=col: self.sort_by(c))
        self._apply_attention_theme()
        for key, periods in self.expert_columns.items():
            self.expert_menu.add_command(label=names[key], command=lambda robot=key: self._go_to_expert(robot))
            mark = "−" if key in self.expanded_experts else "+"
            label = f"{mark} {names[key]}" if periods else names[key]
            self.tree.column(key, width=max(126, self.ui.theme.font.measure(label) + 23), stretch=False)
            self.tree.heading(key, text=label, command=lambda robot=key: self._toggle_expert(robot))
            for tf in periods:
                width = self.ui.theme.font.measure("-100,00% · 99.999 op.") + 14
                self.tree.column(f"{key}/{tf}", width=width, anchor="e", stretch=False)
                self.tree.heading(f"{key}/{tf}", text=tf)
        self.tree.configure(displaycolumns=visible)

    def _go_to_expert(self, key):
        columns = self.tree["displaycolumns"]
        widths = [self.tree.column(col, "width") for col in columns]
        self.tree.xview_moveto(sum(widths[:columns.index(key)]) / sum(widths))

    def _toggle_expert(self, key):
        if self.expert_columns[key]:
            self.expanded_experts.symmetric_difference_update({key})
            self.show(self._inventory)

    def refresh_experts(self):
        if self._inventory:
            self.show(self._inventory)

    def _update_expert_cells(self, symbol):
        results = self.ui.inventory_runs.get(symbol, {})
        for key, periods in self.expert_columns.items():
            runs = results.get(key, {})
            label = f"{len(runs)} TF testado(s)" if runs else "Sem teste"
            if not catalog.batch_eligible(key):
                label = "Operação manual"
            self.tree.set(symbol, key, label)
            for tf in periods:
                run = runs.get(tf)
                metrics = run["metrics"] if run else {}
                percent = asset_table._metric_number(metrics.get("return_pct"))
                value = fmt_num(100 * percent, 2, "%") if percent is not None else "—"
                count = asset_table._metric_number(metrics.get("trades"))
                if count is not None and percent is not None:
                    value += f" · {fmt_int(count)} op."
                self.tree.set(symbol, f"{key}/{tf}", value)

    def _clicked(self, event):
        if self.tree.identify_region(event.x, event.y) != "cell":
            return None
        iid, column = self.tree.identify_row(event.y), self._column_at(event.x)
        if not iid:
            return None
        if column == COL_FAVORITE:
            self.ui.toggle_favorite(self.rows[iid]["symbol"])
            return "break"
        if column == COL_SELECTED:
            self.toggle_checked([iid])
            return "break"
        robot, timeframe = self._expert_at(column)
        if column == asset_table.COL_SYMBOL or robot:
            # A seleção da linha acontece primeiro; o menu abre logo depois, no ponto do clique.
            self.tree.after_idle(lambda: self._cell_menu(iid, robot, timeframe, event.x_root, event.y_root))
        return None

    def _expert_at(self, column):
        if column in self.expert_columns:
            return column, None
        key, _, timeframe = str(column or "").rpartition("/")
        return (key, timeframe) if key in self.expert_columns else (None, None)

    def _cell_menu(self, symbol, robot=None, timeframe=None, x=0, y=0):
        """Menu do clique no ativo ou no Expert: backtest dali, com o Expert e o timeframe já escolhidos."""
        names = {item.key: item.name for item in self.ui.robots_panel.robots}
        menu = self.cell_menu = tk.Menu(self.tree, tearoff=0)
        self.ui.theme.style_menu(menu)
        where = f"{symbol} {timeframe}" if timeframe else symbol
        if robot:
            name = names.get(robot, robot.split(":", 1)[-1])
            eligible = catalog.batch_eligible(robot) and robot in names
            menu.add_command(label=f"Backtest de {name} em {where}…" if eligible else f"{name}: operação manual",
                             state="normal" if eligible else "disabled",
                             command=lambda: self.backtest_from(symbol, robot, timeframe))
        menu.add_command(label=f"Backtest de {symbol}…", command=lambda: self.backtest_from(symbol))
        menu.add_separator()
        menu.add_command(label="Analisar", command=self.analyze)
        menu.add_command(label="Dashboard do ativo", command=self.open_dashboard)
        menu.tk_popup(x, y)
        return menu

    def backtest_from(self, symbol, robot=None, timeframe=None):
        """Abre o diálogo de backtest só com as séries do ativo, o Expert marcado e os timeframes para escolher."""
        series = [item for item in self.series_by_symbol.get(symbol, ()) if item["rows"]]
        if self.backtests_running:
            self.ui.update_status("Já há uma bateria de backtests rodando; aguarde ou cancele antes de iniciar outra.")
            return None
        if not series:
            self.ui.update_status(f"{symbol} não tem série gravada para o backtest.")
            return None
        dialog = getattr(self, "dialog", None)
        if dialog and dialog.window.winfo_exists():
            dialog.window.destroy()
        self.dialog = BacktestDialog(self.ui, series, self.ui.robots_panel.robots,
                                     lambda chosen, scope, expanded: self.run_backtests(scope, chosen, expanded=expanded),
                                     inventory=self._inventory, robot_keys=(robot,) if robot else (),
                                     timeframe=timeframe)
        return self.dialog

    def _column_at(self, x):
        index = int(self.tree.identify_column(x).lstrip("#") or 0) - 1
        columns = self.tree["displaycolumns"]
        return columns[index] if 0 <= index < len(columns) else None

    def _double_clicked(self, event):
        if self._column_at(event.x) in (COL_FAVORITE, COL_SELECTED):
            return "break"
        self.analyze()
        return None

    # --- marcação ---------------------------------------------------------------------

    def toggle_checked(self, iids):
        for iid in iids:
            self.checked.symmetric_difference_update({iid})
        self._refresh_checks()

    def check_all(self):
        self.checked = set(self.tree.get_children())
        self._refresh_checks()

    def uncheck_all(self):
        self.checked = set()
        self._refresh_checks()

    def checked_items(self):
        return [item for symbol in self.tree.get_children() if symbol in self.checked
                for item in self.series_by_symbol[symbol] if item["rows"]]

    def _refresh_checks(self):
        for iid in self.tree.get_children():
            self.tree.set(iid, COL_SELECTED, self.ui.theme.glyphs(
                asset_table.CHECK_ON if iid in self.checked else asset_table.CHECK_OFF))
        self._update_buttons()

    def selected(self):
        selection = self.tree.selection()
        if not selection:
            return None
        symbol = selection[0]
        return next((item for item in self.series_by_symbol.get(symbol, ())
                     if self._timeframe(item) == self.series_choice.get()), self.rows.get(symbol))

    def _update_buttons(self):
        selected = self.selected()
        state = ["!disabled"] if selected else ["disabled"]
        self.dashboard_button.configure(text=f"Dashboard · {selected['symbol']}" if selected else "Dashboard do ativo")
        for button in (self.analyze_button, self.select_button, self.export_button, self.benchmark_button,
                       self.dashboard_button):
            button.state(state)
        count = len(self.checked_items())
        symbols = len(self.checked)
        self.count_label.config(text=f"{symbols} ativo(s) selecionado(s)" +
                                (f" em {count} série(s)" if count != symbols else ""))
        busy = self.backtests_running
        self.backtest_button.config(text=f"Iniciar Backtest ({symbols} ativo{'s' if symbols != 1 else ''})"
                                    if count else "Iniciar Backtest")
        self.backtest_button.state(["!disabled"] if count and not busy else ["disabled"])

    def profit_changed(self, symbol):
        """Reflete o resultado publicado, inclusive quando surge um novo timeframe."""
        if symbol in self.rows:
            self.show(self._inventory)

    # --- ações da linha em destaque ---------------------------------------------------

    def analyze(self):
        item = self.selected()
        if item:
            self.ui.open_analysis(item["symbol"], item["timeframe"])

    def open_dashboard(self):
        item = self.selected()
        if item:
            self.ui.laboratory_panel.open_campaign_presets(symbol=item["symbol"], heatmap=True)

    def add_to_selection(self):
        item = self.selected()
        if item:
            self.ui.select_symbols([item["symbol"]])

    def export(self, fmt):
        item = self.selected()
        if item:
            self.ui.export_table(item["table"], fmt)

    def edit_benchmark(self):
        item = self.selected()
        if not item:
            return
        symbol = item["symbol"]
        answer = simpledialog.askstring(
            "Benchmark", f"Índice de referência de {symbol} (em branco = nenhum):",
            initialvalue=self.ui.benchmarks.get(symbol, ""), parent=self.frame)
        if answer is not None:
            self.ui.set_benchmark(symbol, answer.strip())

    # --- bateria de backtests ---------------------------------------------------------

    @property
    def backtests_running(self):
        return self.runner is not None and self.runner.running

    def tester_account(self):
        if getattr(self.ui.app, "offline", False):
            return None
        connector = getattr(self.ui.app, "mt5_connector", None)
        info = connector.account_summary() if connector is not None and connector.is_initialized else None
        return info if info and info.get("demo") else None

    def open_campaign(self):
        ui = self.ui
        db = ui.app.db_manager
        if db is None or not db.is_connected():
            messagebox.showerror("Campanha", "Abra a base de dados para preparar ou retomar uma campanha.",
                                 parent=self.frame)
            return
        if self.backtests_running or not self._inventory:
            self.show_campaign()
            return
        if self.campaign_scope is not None and self.campaign_scope.window.winfo_exists():
            self.campaign_scope.window.lift()
            return
        inventory = [item for item in self._inventory if item["rows"]]
        self.campaign_scope = BacktestDialog(ui, inventory, ui.robots_panel.robots, self.prepare_campaign,
                                             inventory=inventory, checked=self.checked_items(),
                                             on_history=self.show_campaign)

    def prepare_campaign(self, robots, series, _expanded):
        from mt5_extracao.broker_daily import from_connector

        scope = self.campaign_scope
        if scope.operational_matrix.get():
            from mt5_extracao.robots import campaign_matrix
            from .campaign_matrix import CampaignMatrixWindow
            db, config = self.ui.app.db_manager, self.ui.app.config
            path = scope.campaign_plan.get().strip()
            scope.set_preparing(True)

            def shown(matrix_id, error):
                if not scope.window.winfo_exists():
                    return
                scope.set_preparing(False)
                if error:
                    scope.note.configure(text=str(error))
                    return
                scope.window.destroy()
                CampaignMatrixWindow(self, matrix_id)

            def preview():
                design = campaign_matrix.read_design(path) if path else None
                return campaign_matrix.save_preview(
                    db, campaign_matrix.preview(db, config, robots, selected_series=series, design=design))

            self.ui.run_bg(preview, shown)
            return
        pairs = BacktestDialog.pairs(robots, series, include_incompatible=True)
        db, config = self.ui.app.db_manager, self.ui.app.config
        read_calendar = from_connector(getattr(self.ui.app, "mt5_connector", None))
        common_window = scope.same_native_window.get()
        scope.set_preparing(True)

        def done(batch_id, error):
            if not scope.window.winfo_exists():
                return
            if error:
                scope.set_preparing(False)
                scope.note.configure(text=str(error))
                return
            scope.window.destroy()
            self.show_campaign(batch_id)

        self.ui.run_bg(lambda: campaign.prepare(db, config, pairs, read_broker_calendar=read_calendar,
                                                 same_native_window=common_window), done)

    def show_campaign(self, batch_id=None):
        preview = self.campaign_preview
        if preview is None or not preview.window.winfo_exists():
            self.campaign_preview = CampaignPreview(self, batch_id)
        else:
            preview.window.lift()
            if batch_id:
                preview.open(batch_id)
            else:
                preview.refresh()

    def run_campaign(self, batch_id, entries):
        if self.backtests_running:
            messagebox.showinfo("Campanha", "Aguarde o backtest em andamento em Minha base.", parent=self.frame)
            return False
        ui = self.ui

        def event(value):
            ui.call_in_ui(self._campaign_event, batch_id, value)

        try:
            executor = campaign.executor(ui.app.db_manager, ui.app.config, batch_id, entries, ui.robots_panel.robots,
                                         self.tester_account, offline=getattr(ui.app, "offline", False), on_event=event)
        except ValueError as error:
            messagebox.showerror("Campanha", str(error), parent=self.frame)
            return False
        self._start_runner(executor, sum(entry["state"] in RUNNABLE for entry in entries))
        return True

    def _campaign_event(self, batch_id, event):
        self._batch_event(event)
        preview = self.campaign_preview
        if (event["kind"] == runner.FINISHED and preview is not None and preview.window.winfo_exists()
                and preview.batch_id == batch_id):
            preview.refresh(error=self.runner.error)

    def start_backtest(self):
        series = self.checked_items()
        if not series or self.backtests_running:
            return
        robots = self.ui.robots_panel.robots
        if getattr(self, "dialog", None) and self.dialog.window.winfo_exists():
            self.dialog.window.lift()
            return
        self.dialog = BacktestDialog(self.ui, series, robots,
                                     lambda chosen, scope, expanded: self.run_backtests(scope, chosen, expanded=expanded),
                                     inventory=self._inventory)

    def run_backtests(self, series, robots, governor=None, *, expanded=False):
        """Monta as combinações (série x robô) e as roda em segundo plano. Devolve o executor (None se nada roda)."""
        if self.backtests_running:
            return None
        robots = [robot for robot in robots if catalog.batch_eligible(robot.key)]
        from mt5_extracao.robots import mt5_tools
        ui = self.ui
        db, config = ui.app.db_manager, getattr(ui.app, "config", None)
        if not db or not db.is_connected():
            messagebox.showerror("Backtest", "Banco de dados não disponível: não é possível gravar os testes.",
                                 parent=self.frame)
            return None
        setup = None
        if getattr(ui.app, "offline", False) and any(robot.kind == catalog.MQL5 for robot in robots):
            ui.log("Robôs MQL5 precisam do Strategy Tester. Reabra sem --offline para incluí-los no lote.")
            robots = [robot for robot in robots if robot.kind != catalog.MQL5]
        if any(r.kind == catalog.MQL5 for r in robots):
            setup, robots = self._mql5_setup(config, robots, mt5_tools)
        pairs = BacktestDialog.pairs(robots, series)
        jobs = [runner.Job(robot, item["symbol"], item["timeframe"]) for robot, item in pairs]
        if not jobs:
            ui.update_status("Nenhum robô pode executar as séries selecionadas.")
            return None
        options = None
        if expanded:
            from mt5_extracao.broker_daily import from_connector

            derived = {budget.job_key(robot.key, item["symbol"], item["timeframe"]): item["aggregate_from"]
                       for robot, item in pairs if "aggregate_from" in item}
            options = dict(aggregate_sources=derived, private_native=True,
                           read_broker_calendar=from_connector(getattr(ui.app, "mt5_connector", None)))
            if governor is None:
                limits = runner.limits_from_config(config)
                limits["max_workers"] = 1
                governor = runner.ResourceGovernor(**limits)

        executor = runner.BatchRunner(db, config, jobs, governor=governor, mql5_setup=setup,
                                      prepare_options=options,
                                      native_account=self.tester_account if expanded and setup is None and
                                      any(job.robot.kind == catalog.MQL5 for job in jobs) else None,
                                      on_event=lambda event: ui.call_in_ui(self._batch_event, event))
        return self._start_runner(executor, len(jobs), cli_resume=not expanded)

    def _start_runner(self, executor, total, *, cli_resume=False):
        ui = self.ui
        self.progress_var.set(0)
        self.progress_label.config(text=f"Preparando {total} backtest(s)...")
        self.cancel_button.state(["!disabled"])
        self.progress_frame.pack(fill=tk.X, side=tk.BOTTOM, pady=(10, 0), before=self.tree_frame)
        self._fit_journey()
        ui.log(f"Bateria de backtests iniciada: {total} combinação(ões) a executar.")
        self.runner = executor
        ui.log(f"Checkpoint do lote: {self.runner.batch_id}." +
               (" Retomada pela CLI com --batch-id." if cli_resume else ""))
        self.runner.start()
        self._update_buttons()
        return self.runner

    def _mql5_setup(self, config, robots, mt5_tools):
        """O executor prepara um perfil privado e mantém o terminal operacional aberto."""
        return None, robots

    def cancel_backtest(self):
        if self.runner is not None:
            self.runner.cancel()
            self.cancel_button.state(["disabled"])
            self.progress_label.config(text="Cancelando: Python para entre blocos; o Tester nativo retorna antes de liberar o terminal...")

    def _batch_event(self, event):
        ui, kind = self.ui, event["kind"]
        if kind == runner.FINISHED:
            self.progress_frame.pack_forget()
            self._fit_journey()
            partial = bool(self.runner and (self.runner.budget.reason or self.runner.error))
            label = "Backtests interrompidos" if partial else "Backtests concluídos"
            text = f"{label}: {event['ok']} testado(s), {event['failed']} com falha"
            if event["canceled"]:
                text += f", {event['canceled']} cancelado(s)"
            if event.get("blocked"):
                text += f", {event['blocked']} bloqueado(s)"
            if partial:
                text += ": " + (self.runner.error or self.runner.budget.reason)
            ui.update_status(text + ".")
            ui.log(text + ". Veja o resultado na coluna Robô Lucrativo e na aba Robôs.")
            self._update_buttons()
            ui.robots_panel.reload()
            return
        job = event["job"]
        usage = f"(CPU: {event['cpu']:.0f}% | RAM: {event['ram']:.0f}%)"
        if kind == runner.STARTED:
            text = f"Executando Backtest {event['index']}/{event['total']}: {job.symbol} + {job.robot.name} {usage}"
            ui.update_status(text)
            self.progress_label.config(text=text + f" · {event['workers']} em paralelo")
        elif kind == runner.DONE:
            self.progress_var.set(100.0 * event["completed"] / max(1, event["total"]))
            if event["run"] is None:
                outcome = "inelegível" if event.get("status") == "ineligible" else "não rodou"
                ui.log(f"Backtest de {job.robot.name} em {job.symbol} ({job.timeframe}) {outcome}: {event['error']}")
            else:
                ui.backtest_recorded(event["run"])
