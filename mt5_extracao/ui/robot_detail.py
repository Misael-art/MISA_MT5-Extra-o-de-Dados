"""Painel do robô (aba "Robôs"): visão geral, testes, bateria de segurança e tempo real."""
import os
from datetime import datetime
import tkinter as tk
from tkinter import ttk

from mt5_extracao import study, timeframes
from mt5_extracao.ui.components import ScrollableContent
from mt5_extracao.ui.super_atr_signals import SuperAtrSignalsPanel
from mt5_extracao.robots.super_atr_signals import ROBOT_KEY
from mt5_extracao.ui.visual_tokens import SPACING
from mt5_extracao.robots import backtest, catalog, risk
from mt5_extracao.ui.theme import Tooltip, card, fmt_int, fmt_num, scrolled_tree

# nível -> (ícone, texto, estilo): cor sempre acompanhada de ícone e texto
RISK_STYLES = {risk.LOW: ("✓", "Risco baixo", "Good.TLabel"),
               risk.MODERATE: ("⚠", "Risco moderado", "Warn.TLabel"),
               risk.HIGH: ("✕", "Risco alto", "Bad.TLabel"),
               risk.UNKNOWN: ("?", "Risco não avaliado", "Surface.TLabel")}

SOURCE_DEFAULTS = "Padrão do código"

BATTERY_TEXT = (
    "A bateria de segurança confere três grupos de itens e explica cada reprovação:\n\n"
    "• Código e preset: compila sem erros, stop obrigatório, sem martingale, grid ou preço médio, toda ordem "
    "passando pela camada de segurança, sem DLL externa, risco e limites dentro dos tetos.\n"
    "• Estatística: pelo menos 200 operações, profit factor acima de 1,3, expectativa positiva com custos, "
    "drawdown de Monte Carlo dentro do limite, teste fora da amostra, robustez de ±20% e estresse de custos.\n"
    "• Operação em demo: dias rodando, desvio em relação ao backtest e teste do botão de parada "
    "(ainda não disponível).\n\n"
    "Por enquanto, pela linha de comando:")


def battery_text(robot) -> str:
    """Texto da aba Bateria: a explicação e o comando ou, se já rodou, o resultado da bateria mais recente."""
    slug = robot.key.split(":", 1)[1]
    command = f"  mt5x robots battery {slug}"
    if not robot.checks:
        return f"{BATTERY_TEXT}\n\n{command}"
    check = robot.checks[0]
    lines = [("✓ Aprovada" if check["approved"] else "✗ Reprovada") + f" em {check['created_at'][:16]}" +
             (f", preset {check['preset']}" if check["preset"] else "") +
             f" · código e preset: {check['static_status']} · estatística: {check['statistical_status']}"]
    if check["approved"] and not check["allows_real"]:
        lines.append("Sem a parte de código conferida, o robô não é liberado para conta real.")
    for item in check["items"]:
        lines.append(f"{item['icon']} {item['name']}: {item['detail']}")
        if item["fix"] and item["status"] != "ok":
            lines.append(f"      {item['fix']}")
    lines += ["", "Aprovação não é garantia de resultado. Para rodar de novo:", command]
    return "\n".join(lines)

LIVE_TEXT_MQL5 = (
    "Use PLAY no card para revisar ativo, preset, histórico, carteira e riscos antes de autorizar a conta. "
    "São duas confirmações; histórico negativo exige uma adicional.\n\n"
    "Demo permite histórico negativo após as confirmações e a conferência de segurança. Conta REAL exige "
    "bateria completa, período comprovado em demo e autorização específica, com tarja vermelha.\n\n"
    "O Expert MQL5 envia as ordens pela Safety. STOP encerra só sua sessão; posições e ordens existentes "
    "permanecem na conta e precisam de acompanhamento. PARAR TUDO continua disponível pela CLI: mt5x robots stop.\n\n"
    "REPLAY e BACKTEST são simulações históricas no Strategy Tester, sem ordens na conta. O REPLAY abre o modo "
    "visual para assistir, pausar e parar. Ambos geram relatório e preservam o terminal já aberto.")

LIVE_TEXT_PYTHON = (
    "Esta é uma estratégia de pesquisa: roda backtest com a sua base e não opera no MetaTrader 5.\n\n"
    "Para operar, ela precisa de uma versão em MQL5 sobre a camada de segurança do HADOUKEN. "
    "Este programa nunca envia ordens.")


# (legenda, chave em metrics, formato, dica)
RUN_TILES = (("Operações", "trades", "int", "Operações fechadas no período."),
             ("Acerto", "win_rate", "pct", "Parcela das operações que terminaram com lucro."),
             ("Profit factor", "profit_factor", "num", "Soma dos lucros dividida pela soma das perdas. Acima de 1 ganha "
                                                       "mais do que perde; a validação exige mais de 1,3. Sem perdas, "
                                                       "o PF é indefinido e não satisfaz esse critério."),
             ("Expectativa", "expectancy_r", "r", "Resultado médio por operação, em múltiplos do risco inicial (R)."),
             ("Resultado", "return_pct", "pct", "Resultado sobre o capital inicial, já com spread, slippage e corretagem."),
             ("Queda máxima", "max_drawdown_pct", "pct", "Maior queda do capital desde um pico, nas operações fechadas."))


def format_metric(value, kind):
    if value is None:
        return "—"
    if kind == "int":
        return fmt_int(value)
    if kind == "pct":
        return fmt_num(value * 100, 1, "%")
    return fmt_num(value, 2, " R" if kind == "r" else "")


def draw_equity(canvas, points, theme, labels=True):
    """
    Curva de capital das operações fechadas: uma linha, a referência do capital inicial tracejada e,
    com labels=True, os valores mínimo, máximo e final. Devolve a função que converte x em ponto (para o cursor).
    """
    c = theme.colors
    canvas.delete("all")
    width, height = max(canvas.winfo_width(), 40), max(canvas.winfo_height(), 20)
    values = [p[1] for p in points]
    if len(values) < 2:
        canvas.create_text(8, height / 2, anchor="w", fill=c["muted"], font=theme.font_small,
                           text="Nenhuma operação no período.")
        return None
    low, high = min(values), max(values)
    span = (high - low) or 1.0
    left, right = 6, (86 if labels else 6)
    top, bottom = (10, 10) if labels else (3, 3)

    def x_of(i):
        return left + i * (width - left - right) / (len(values) - 1)

    def y_of(v):
        return top + (high - v) * (height - top - bottom) / span

    canvas.create_line(left, y_of(values[0]), width - right, y_of(values[0]), fill=c["axis"], dash=(3, 3))
    coords = [n for i, v in enumerate(values) for n in (x_of(i), y_of(v))]
    canvas.create_line(*coords, fill=c["series"][0], width=2, joinstyle="round")
    if labels:
        x = width - right + 6
        marks = {"máx.": high, "mín.": low, "final": values[-1]}
        used = []
        for name, value in sorted(marks.items(), key=lambda kv: -kv[1]):
            y = min(max(y_of(value), 8), height - 8)
            while any(abs(y - other) < 13 for other in used):     # rótulos não se sobrepõem
                y += 13
            used.append(y)
            canvas.create_text(x, y, anchor="w", fill=c["ink2"], font=theme.font_small,
                               text=f"{name} {fmt_int(value)}")
        canvas.create_oval(x_of(len(values) - 1) - 4, y_of(values[-1]) - 4, x_of(len(values) - 1) + 4,
                           y_of(values[-1]) + 4, fill=c["series"][0], outline=c["surface"], width=2)

    def locate(x):
        i = round((x - left) * (len(values) - 1) / max(1, width - left - right))
        i = min(max(i, 0), len(values) - 1)
        return i, x_of(i), y_of(values[i])
    return locate


class RobotDetail:
    def __init__(self, parent, ui):
        self.ui = ui
        self.theme = ui.theme
        self.robot = None
        self._active_request = None
        self._shown_request = None
        body = card(parent, padding=14)
        self.frame = body.master

        self.title = ttk.Label(body, text="Robôs", style="Title.TLabel", wraplength=420, justify=tk.LEFT)
        self.title.pack(anchor="w")
        self.subtitle = ttk.Label(body, text="Clique em um card para ver os detalhes.", style="Muted.TLabel",
                                  wraplength=420, justify=tk.LEFT)
        self.subtitle.pack(anchor="w", pady=(2, 8))

        self.tabs = ttk.Notebook(body, style="Compact.TNotebook")
        self.tabs.pack(fill=tk.BOTH, expand=True)
        overview = ttk.Frame(self.tabs, style="Surface.TFrame", padding=10)
        tests = ttk.Frame(self.tabs, style="Surface.TFrame", padding=10)
        battery = ttk.Frame(self.tabs, style="Surface.TFrame", padding=10)
        live = ttk.Frame(self.tabs, style="Surface.TFrame", padding=10)
        for tab, text in ((overview, "Visão geral"), (tests, "Backtest"), (battery, "Bateria"), (live, "Tempo real")):
            self.tabs.add(tab, text=text)

        self.tests_viewport = ScrollableContent(tests, self.theme)
        self.tests_viewport.pack(fill=tk.BOTH, expand=True)
        tests = self.tests_viewport.content

        # Visão geral
        self.description = ttk.Label(overview, text="", style="Surface.TLabel", wraplength=400, justify=tk.LEFT)
        self.description.pack(anchor="w")
        self.notes = ttk.Label(overview, text="", style="Warn.TLabel", wraplength=400, justify=tk.LEFT)
        self.notes.pack(anchor="w", pady=(6, 0))
        values_row = ttk.Frame(overview, style="Surface.TFrame")
        values_row.pack(fill=tk.X, pady=(10, 4))
        ttk.Label(values_row, text="Valores de", style="Muted.TLabel").pack(side=tk.LEFT)
        self.source_var = tk.StringVar(value=SOURCE_DEFAULTS)
        self.source_combo = ttk.Combobox(values_row, textvariable=self.source_var, state="readonly", width=24)
        self.source_combo.pack(side=tk.LEFT, padx=(6, 0))
        self.source_combo.bind("<<ComboboxSelected>>", lambda e: self._show_values())
        self.risk_label = ttk.Label(overview, text="", style="Surface.TLabel")
        self.risk_label.pack(anchor="w")
        self.risk_reasons = ttk.Label(overview, text="", style="Muted.TLabel", wraplength=400, justify=tk.LEFT)
        self.risk_reasons.pack(anchor="w", pady=(0, 8))
        actions = ttk.Frame(overview, style="Surface.TFrame")
        actions.pack(fill=tk.X, side=tk.BOTTOM, pady=(8, 0))
        self.folder_button = ttk.Button(actions, text="Abrir a pasta do robô", command=self.open_folder)
        self.folder_button.pack(side=tk.LEFT)
        self.files_label = ttk.Label(actions, text="", style="Muted.TLabel")
        self.files_label.pack(side=tk.LEFT, padx=(10, 0))
        tree_frame, self.inputs_tree = scrolled_tree(overview, ("Valor", "Descrição"), (95, 180), height=6,
                                                     xscroll=True)
        self.inputs_tree.configure(show="tree headings")
        self.inputs_tree.heading("#0", text="Parâmetro", anchor="w")
        self.inputs_tree.column("#0", width=110, stretch=False)
        self.inputs_tree.column("Valor", width=95, stretch=False)
        tree_frame.pack(fill=tk.BOTH, expand=True)

        # Backtest
        self.tests_text = ttk.Label(tests, text="", style="Surface.TLabel", wraplength=400, justify=tk.LEFT)
        self.tests_text.pack(anchor="w")
        self.run_box = ttk.Frame(tests, style="Surface.TFrame")
        ttk.Label(self.run_box, text="Seleção para o próximo teste", style="Heading.TLabel").pack(anchor="w", pady=(8, 0))
        controls = ttk.Frame(self.run_box, style="Surface.TFrame")
        self.run_controls = controls
        self.run_control_cells = [ttk.Frame(controls, style="Surface.TFrame") for _ in range(4)]
        controls.pack(fill=tk.X, pady=(8, 0))
        self.symbol_var, self.timeframe_var = tk.StringVar(), tk.StringVar()
        self.period_var = tk.StringVar(value=study.PERIODS[-1][0])
        for column, (label, var, width) in enumerate((("Ativo", self.symbol_var, 10),
                                                      ("Timeframe", self.timeframe_var, 10),
                                                      ("Período", self.period_var, 8))):
            ttk.Label(self.run_control_cells[column], text=label, style="Muted.TLabel").pack(anchor="w")
            combo = ttk.Combobox(self.run_control_cells[column], textvariable=var, state="readonly", width=width)
            combo.pack(anchor="w", fill=tk.X)
            setattr(self, ("symbol", "timeframe", "period")[column] + "_combo", combo)
        self.period_combo.configure(values=[label for label, _days in study.PERIODS])
        self.symbol_combo.bind("<<ComboboxSelected>>", lambda e: self._symbol_changed())
        self.run_button = ttk.Button(self.run_control_cells[3], text="Rodar backtest", style="Accent.TButton", command=self.run_backtest)
        self.run_button.pack(anchor="w", side=tk.BOTTOM)
        controls.bind("<Configure>", self._layout_run_controls, add="+")
        self.result_context = ttk.Label(self.run_box, text="", style="Muted.TLabel", wraplength=400, justify=tk.LEFT)
        self.result_context.pack(anchor="w", fill=tk.X, pady=(6, 0))
        self.execution_status = ttk.Label(self.run_box, text="", style="Muted.TLabel", wraplength=400, justify=tk.LEFT)
        self.execution_status.pack(anchor="w", fill=tk.X)
        self.run_status = ttk.Label(self.run_box, text="", style="Muted.TLabel", wraplength=400, justify=tk.LEFT)
        self.run_status.pack(anchor="w", pady=(6, 4))
        self.scope_compare_button = ttk.Button(self.run_box, text="Comparar lote desta revisão", command=self.compare_scope)
        self.scope_compare_button.pack(anchor="w", pady=(0, 6)); self.scope_compare_button.state(['disabled'])
        tiles = ttk.Frame(self.run_box, style="Surface.TFrame")
        tiles.pack(fill=tk.X)
        self.run_tiles = {}
        for index, (label, key, _kind, tip) in enumerate(RUN_TILES):
            tiles.columnconfigure(index % 3, weight=1, uniform="run")
            cell = ttk.Frame(tiles, style="Surface.TFrame")
            cell.grid(row=index // 3, column=index % 3, sticky="w", pady=(0, 6))
            value = ttk.Label(cell, text="—", style="Heading.TLabel")
            value.pack(anchor="w")
            ttk.Label(cell, text=label, style="Muted.TLabel").pack(anchor="w")
            Tooltip(cell, tip, self.theme)
            self.run_tiles[key] = value
        self.equity_canvas = tk.Canvas(self.run_box, height=130, highlightthickness=0, borderwidth=0,
                                       background=self.theme.colors["surface"])
        self.equity_canvas.pack(fill=tk.BOTH, expand=True, pady=(2, 0))
        self.equity_canvas.bind("<Configure>", lambda e: self._draw_run())
        self.equity_canvas.bind("<Motion>", self._hover)
        self.equity_canvas.bind("<Leave>", lambda e: self._hover(None))
        self.equity_readout = ttk.Label(self.run_box, text="", style="Muted.TLabel")
        self.equity_readout.pack(anchor="w")
        self.shown_run = None
        self._locate = None

        self.validations_box = ttk.Frame(tests, style="Surface.TFrame")
        head = ttk.Frame(self.validations_box, style="Surface.TFrame")
        head.pack(fill=tk.X, pady=(8, 4))
        ttk.Label(head, text="Validações gravadas", style="Heading.TLabel").pack(side=tk.LEFT)
        self.validate_button = ttk.Button(head, text="Validar estratégias...",
                                          command=lambda: self.ui.open_strategy_dialog("validate"))
        self.validate_button.pack(side=tk.RIGHT)
        Tooltip(self.validate_button, "Walk-forward, robustez de ±20% e Monte Carlo com a sua base. É a validação, "
                                      "e não um backtest isolado, que aprova ou reprova a estratégia.", self.theme)
        tests_frame, self.tests_tree = scrolled_tree(
            self.validations_box, ("Ativo", "Timeframe", "Veredito", "Profit factor", "Operações", "Drawdown"),
            (70, 70, 90, 80, 70, 70), ("w", "w", "w", "e", "e", "e"), height=3)
        tests_frame.pack(fill=tk.X)

        # Bateria e tempo real
        self.battery_viewport = ScrollableContent(battery, self.theme)
        self.battery_viewport.pack(fill=tk.BOTH, expand=True)
        self.battery_viewport.canvas.bind("<Map>", self.battery_viewport.refresh_layout, add="+")
        self.battery_text = ttk.Label(self.battery_viewport.content, text="", style="Surface.TLabel",
                                      wraplength=400, justify=tk.LEFT)
        self.battery_text.pack(anchor="w", fill=tk.X)
        self.battery_viewport.content.bind(
            "<Configure>", lambda event: self.battery_text.configure(wraplength=max(1, event.width - 4)), add="+")
        self.live_text = ttk.Label(live, text="", style="Surface.TLabel", wraplength=400, justify=tk.LEFT)
        self.live_text.pack(anchor="w")
        self.live_signals = SuperAtrSignalsPanel(live, ui)

        self._wrapped = (self.title, self.subtitle, self.description, self.notes, self.risk_reasons,
                         self.tests_text, self.run_status, self.live_text,
                         self.result_context, self.execution_status)
        self.theme.on_change(self._theme_changed)
        for label in self._wrapped:
            # A quebra segue a largura alocada; o pedido de largura fica fixo (width=1),
            # senão o rótulo devolve à grade uniforme do painel uma largura que depende
            # da própria quebra e o arredondamento oscila 1 px para sempre (1340x880).
            label.configure(width=1)
            label.pack_configure(fill=tk.X)
            label.bind("<Configure>", self._rewrap, add="+")
        for variable in (self.symbol_var, self.timeframe_var, self.period_var):
            variable.trace_add("write", lambda *_: self._update_result_context())
        self.show(None)

    def _layout_run_controls(self, event):
        widths = [cell.winfo_reqwidth() for cell in self.run_control_cells]
        gap = SPACING["sm"]
        columns = 4 if sum(widths) + 3 * gap <= event.width else (
            2 if max(widths[0], widths[2]) + max(widths[1], widths[3]) + gap <= event.width else 1)
        for index, cell in enumerate(self.run_control_cells):
            self.run_controls.columnconfigure(index, weight=1 if index < columns else 0)
            cell.grid(row=index // columns, column=index % columns, sticky="nsew",
                      padx=(0, gap if index % columns < columns - 1 else 0), pady=(0, gap))

    def _selection_context(self):
        symbol, label = self.symbol_var.get(), self.timeframe_var.get()
        tf = timeframes.parse(label)
        item = next((item for item in self.ui.symbol_series.get(symbol, []) if item["timeframe"] == label), {})
        return (self.robot.key if self.robot else None, symbol, tf.name if tf else label, self.period_var.get(),
                str(item.get("start")), str(item.get("end")), item.get("rows"))

    def _update_result_context(self):
        if not getattr(self, "shown_run", None):
            self.result_context.config(text="")
            return
        if self._shown_request == self._selection_context():
            text = "Resultado do teste executado para esta seleção."
        elif self._shown_request is None:
            text = "Resultado armazenado: confira ativo, período e data abaixo. Execute para avaliar a seleção atual."
        else:
            text = "Resultado anterior: a seleção ou a base mudou. Execute novamente para atualizar."
        self.result_context.config(text=text)

    def _rewrap(self, event):
        # A aba/rolagem reduz a largura útil em relação ao cartão externo.
        # Usa a alocação do próprio rótulo; altura nova não reinicia a geometria.
        width = max(1, event.width - 4)
        if int(float(event.widget.cget("wraplength"))) != width:
            event.widget.configure(wraplength=width)

    def show(self, robot):
        previous_key = self.robot.key if self.robot else None
        self.robot = robot
        if previous_key != (robot.key if robot else None):
            self.execution_status.config(text="")
        if robot is None:
            self.title.config(text="Robôs")
            self.subtitle.config(text="Clique em um card para ver os detalhes.")
            self.live_signals.show(False)
            self.tabs.pack_forget()
            return
        self.tabs.pack(fill=tk.BOTH, expand=True)
        self.title.config(text=robot.name)
        facts = [robot.kind_label, f"versão {robot.version}" if robot.version else "", robot.regime,
                 ", ".join(robot.timeframes), robot.markets, f"estágio: {robot.stage_label}"]
        self.subtitle.config(text=" · ".join(f for f in facts if f))
        self.description.config(text=robot.description or "Sem descrição.")
        self.notes.config(text="\n".join("⚠ " + note for note in robot.notes))
        sources = [SOURCE_DEFAULTS] + [f"Preset {name}" for name in robot.presets]
        self.source_combo.configure(values=sources)
        if self.source_var.get() not in sources:
            self.source_var.set(SOURCE_DEFAULTS)
        self._show_values()
        self.folder_button.state(["!disabled"] if robot.kind == catalog.MQL5 and robot.path else ["disabled"])
        count = len(robot.files)
        self.files_label.config(text=f"{count} arquivo(s): fonte, includes e presets" if count > 1 else "")
        self._show_tests()
        self.battery_text.config(text=battery_text(robot))
        # A altura da janela no canvas é fixa. Substituir um texto curto por
        # outro mais longo pode mudar só a altura pedida, sem emitir Configure.
        self.battery_viewport.refresh_layout()
        has_signals = robot.key == ROBOT_KEY
        self.live_signals.show(has_signals)
        self.live_text.config(text=("Barras M1 do terminal. O cruzamento contrário indica saída e nova entrada. "
                                    "A posição mostrada é a do sinal.") if has_signals else
                              LIVE_TEXT_PYTHON if robot.kind == catalog.PYTHON else LIVE_TEXT_MQL5)

    def _show_values(self):
        """Parâmetros agrupados, com os valores do código ou do preset escolhido, e o risco correspondente."""
        robot = self.robot
        source = self.source_var.get()
        preset = source[len("Preset "):] if source.startswith("Preset ") else None
        values = robot.presets.get(preset, {})
        rating = robot.preset_risks.get(preset, robot.risk)
        icon, label, style = RISK_STYLES[rating.level]
        self.risk_label.config(text=f"{icon} {label}", style=style)
        self.risk_reasons.config(text=rating.summary + "\nA classe vem dos parâmetros; não é garantia.")
        tree = self.inputs_tree
        tree.delete(*tree.get_children())
        parents = {}
        for item in robot.inputs:
            parent = ""
            if item.group:
                if item.group not in parents:
                    parents[item.group] = tree.insert("", tk.END, text=item.group, open=True)
                parent = parents[item.group]
            shown = robot.display_value(item, values.get(item.name))
            changed = shown.split(" (")[0] != robot.display_value(item).split(" (")[0]
            tree.insert(parent, tk.END, text=item.name, values=(shown + (" *" if changed else ""), item.comment))
        if not robot.inputs:
            tree.insert("", tk.END, text="Sem parâmetros legíveis", values=("", "robô sem código-fonte"))

    def _show_tests(self):
        robot = self.robot
        self.tests_tree.delete(*self.tests_tree.get_children())
        self.run_box.pack_forget()
        self.validations_box.pack_forget()
        if robot.kind == catalog.MQL5:
            slug = robot.key.split(":", 1)[1]
            text = ("Use BACKTEST no card para revisar os ativos e timeframes da base com o preset selecionado. "
                    "O plano roda no Strategy Tester, em uma sessão própria do MT5. "
                    "REPLAY usa o mesmo Tester com ticks reais e modo visual. O terminal já aberto é preservado.\n\n"
                    f"Também disponível pela CLI: mt5x robots backtest {slug} --symbol <ativo> --tf <timeframe>.")
            if robot.runs:
                last, m = robot.runs[0], robot.runs[0]["metrics"]
                text += (f"\n\nÚltimo teste ({last['created_at'][:10]}, {last['symbol']} {last['timeframe']}): "
                         f"{fmt_int(m.get('trades'))} operações, profit factor {fmt_num(m.get('profit_factor'))}, resultado "
                         f"{fmt_num(m['return_pct'] * 100 if m.get('return_pct') is not None else None, 1, '%')}, queda máxima "
                         f"{fmt_num(m['max_drawdown_pct'] * 100 if m.get('max_drawdown_pct') is not None else None, 1, '%')}.")
            self.tests_text.config(text=text)
            return
        self.tests_text.config(text="Backtest com as barras da sua base, custos e lote pelo risco. "
                                    "Não garante resultado futuro.")
        self.run_box.pack(fill=tk.BOTH, expand=True)
        self.validations_box.pack(fill=tk.X)
        series = self.ui.symbol_series
        symbols = sorted(series)
        self.symbol_combo.configure(values=symbols)
        last = robot.runs[0] if robot.runs else None
        if self.symbol_var.get() not in symbols:
            self.symbol_var.set(last["symbol"] if last and last["symbol"] in symbols else (symbols[0] if symbols else ""))
        self._symbol_changed()
        self.run_button.state(["!disabled"] if symbols and self._active_request is None else ["disabled"])
        if symbols:
            self.show_run(last)
        else:
            self.show_run(last, "A base está vazia: extraia o histórico de um ativo na aba Ativos.")
        for r in robot.results:
            self.tests_tree.insert("", tk.END, values=(
                r["symbol"], r["timeframe"], "✓ aprovada" if r["approved"] else "✕ reprovada",
                fmt_num(r["profit_factor"]), fmt_int(r["trades"]), fmt_num(r["max_drawdown"] * 100, 1, "%")))
        if not robot.results:
            self.tests_tree.insert("", tk.END, values=("—", "", "nenhuma ainda", "", "", ""))

    def inventory_changed(self):
        """A base mudou (nova extração): atualiza os ativos e timeframes oferecidos para o backtest."""
        if self.robot is not None and self.robot.kind == catalog.PYTHON:
            self._show_tests()

    def _symbol_changed(self):
        """TFs locais crescentes; preserva a seleção, inclusive quando seu alias muda."""
        available = [item["timeframe"] for item in self.ui.symbol_series.get(self.symbol_var.get(), [])]
        source_tf = self.robot.backtest_source_timeframe if self.robot else None
        if source_tf:
            available = [timeframes.parse(tf).label for tf in self.robot.timeframes] if any(
                timeframes.parse(label) is timeframes.parse(source_tf) for label in available) else []
        current_label = self.timeframe_var.get()
        if current_label in available:
            available = [current_label] + available
        labels = timeframes.ordered_unique(available)
        from mt5_extracao.robots.backtest_scope import ALL
        self.timeframe_combo.configure(values=labels + [ALL] if labels and not source_tf else labels)
        if not current_label and labels and not source_tf:
            self.timeframe_var.set(ALL)
        if self.timeframe_var.get() == ALL and labels and not source_tf:
            return
        if self.timeframe_var.get() not in labels:
            current = timeframes.parse(self.timeframe_var.get())
            equivalent = next((label for label in labels if current is not None
                               and timeframes.parse(label) == current), None)
            wanted = set(self.robot.timeframes) if self.robot else set()
            preferred = [label for label in labels if getattr(timeframes.parse(label), "name", "") in wanted]
            default_tf = timeframes.Timeframe.M15.label if source_tf and timeframes.Timeframe.M15.label in labels else None
            self.timeframe_var.set(equivalent or default_tf or (preferred or labels or [""])[-1])

    def run_backtest(self):
        robot, symbol, timeframe = self.robot, self.symbol_var.get(), self.timeframe_var.get()
        if not robot or not symbol or not timeframe or self._active_request is not None:
            return
        from mt5_extracao.robots.backtest_scope import ALL
        if timeframe == ALL:
            series = [item for items in self.ui.symbol_series.values() for item in items]
            period = self.period_var.get()
            days = dict(study.PERIODS).get(period)
            end = max((str(item["end"]) for item in series if item.get("end")), default=str(datetime.now()))
            start = (study.period_start(end, days) if days else
                     min((str(item["start"]) for item in series if item.get("start")), default=None))
            return self.ui.robots_panel.controls.open_scope(robot, symbol=symbol, start=start, end=end,
                is_current=lambda: bool(self.robot and self.robot.key == robot.key)
                and self.symbol_var.get() == symbol and self.timeframe_var.get() == ALL and self.period_var.get() == period)
        source_tf = timeframes.parse_local(robot.backtest_source_timeframe or timeframe)
        item = next((i for i in self.ui.symbol_series.get(symbol, []) if timeframes.parse_local(i["timeframe"]) == source_tf), None)
        days = dict(study.PERIODS).get(self.period_var.get())
        start = study.period_start(item["end"], days) if item else None
        db, config = self.ui.app.db_manager, getattr(self.ui.app, "config", None)
        request = self._selection_context()
        self._active_request = request
        self.run_button.state(["disabled"])
        self.execution_status.config(text=f"Rodando {robot.name} em {symbol} ({timeframe})...")

        def done(run, error):
            self._active_request = None
            self.run_button.state(["!disabled"] if self.symbol_var.get() and self.timeframe_var.get() else ["disabled"])
            if error:
                if self.robot and self.robot.key == robot.key:
                    self.execution_status.config(text=f"Não foi possível rodar {symbol} ({timeframe}): {error}. O resultado exibido não foi atualizado.")
                return
            self.ui.backtest_recorded(run)
            self.ui.log(f"Backtest de {robot.name} em {symbol} {run['timeframe']}: {run['metrics']['trades']} operações.")
            if self.robot and self.robot.key == robot.key:
                self.execution_status.config(text="")
                self.show_run(run, request_context=request)
            self.ui.robots_panel.reload()      # o card passa a mostrar o resultado
        self.ui.run_bg(lambda: backtest.run_python(db, config, robot, symbol, timeframe, start), done)

    def show_run(self, run, empty_text="Escolha o ativo e o período e clique em \"Rodar backtest\".", request_context=None):
        previous = self.shown_run
        if request_context is not None:
            self._shown_request = request_context
        elif not run or not previous or run.get("run_id") != previous.get("run_id"):
            self._shown_request = None
        self.shown_run = run
        receipt=(run or {}).get('metrics',{}).get('backtest_scope')
        self.scope_compare_button.state(['!disabled'] if isinstance(receipt,dict) and receipt.get('batch_id') else ['disabled'])
        self._update_result_context()
        for _label, key, kind, _tip in RUN_TILES:
            self.run_tiles[key].config(text=format_metric(run["metrics"].get(key), kind) if run else "—")
        if run:
            m = run["metrics"]
            notes = [f"{run['symbol']} {run['timeframe']} · {fmt_int(run['bars'])} barras · "
                     f"{run['data_start'][:10]} a {run['data_end'][:10]} · rodado em {run['created_at'][:16]}"]
            from mt5_extracao.composition.presentation import recorded_summary
            notes.extend(recorded_summary(run))
            scope = m.get("backtest_scope")
            if scope:
                identity = scope["preset_identity"]
                notes.append(f"Preset {identity.get('label') or identity['id']} · revisão {identity['revision'] or 'por conteúdo'} · hash {identity['content_hash']}")
                notes.append(f"Plano {scope['batch_id']} · janela solicitada {scope['start']} a {scope['end']}")
            if m.get("skipped_min_lot"):
                notes.append(f"{m['skipped_min_lot']} sinal(is) ignorado(s): lote para o risco abaixo do mínimo.")
            if not m.get("spec_known", True):
                notes.append("Especificação do contrato ausente: valores em dinheiro são aproximados (mt5x specs).")
            from mt5_extracao.analytics.data_eligibility import summary as data_quality_summary
            notes.append(data_quality_summary(m.get("data_quality")))
            if m.get("trades", 0) < 30:
                notes.append("Poucas operações: o resultado diz pouco. Use um período maior e a validação.")
            self.run_status.config(text="\n".join(notes))
        else:
            self.run_status.config(text=empty_text)
        self._draw_run()

    def compare_scope(self):
        receipt = (self.shown_run or {}).get('metrics', {}).get('backtest_scope')
        if isinstance(receipt,dict) and receipt.get('batch_id'):
            from .scope_comparison import ScopeComparisonDialog
            previous=getattr(self,'scope_comparison',None)
            if previous and previous.alive():
                if previous.batch_id==receipt['batch_id']:
                    previous.window.lift();return
                previous.close()
            self.scope_comparison = ScopeComparisonDialog(self.ui, receipt['batch_id'])

    def _draw_run(self):
        self.equity_readout.config(text="")
        points = self.shown_run["equity"] if self.shown_run else []
        if not self.shown_run:
            self.equity_canvas.delete("all")
            self._locate = None
            return
        self._locate = draw_equity(self.equity_canvas, points, self.theme)

    def _hover(self, event):
        """Cursor sobre a curva: mostra a data e o capital do ponto mais próximo."""
        canvas = self.equity_canvas
        canvas.delete("hover")
        if event is None or not self._locate or not self.shown_run:
            self.equity_readout.config(text="")
            return
        index, x, y = self._locate(event.x)
        c = self.theme.colors
        canvas.create_line(x, 0, x, canvas.winfo_height(), fill=c["axis"], tags="hover")
        canvas.create_oval(x - 4, y - 4, x + 4, y + 4, fill=c["series"][0], outline=c["surface"], width=2, tags="hover")
        when, value = self.shown_run["equity"][index]
        initial = self.shown_run["equity"][0][1]
        change = (value / initial - 1) * 100 if initial else 0.0
        self.equity_readout.config(text=f"{when[:16]} · capital {fmt_int(value)} ({fmt_num(change, 1, '%')})")

    def _theme_changed(self):
        self.equity_canvas.configure(background=self.theme.colors["surface"])
        self._draw_run()

    def open_folder(self):
        if self.robot and self.robot.path:
            self.ui._open_path(os.path.dirname(self.robot.path))
