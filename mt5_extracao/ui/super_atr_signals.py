"""Componente de leitura de sinais do MT5 Extração."""
from threading import Thread
import tkinter as tk
from tkinter import ttk

from mt5_extracao.robots.super_atr_signals import PAIRS, SuperAtrSignals, poll_connector
from mt5_extracao.ui.theme import scrolled_tree

_LABELS = {f"{major.name} / {minor.name}": major.name for major, minor in PAIRS.items()}


class SuperAtrSignalsPanel:
    def __init__(self, parent, ui):
        self.ui = ui
        self.monitor = SuperAtrSignals()
        self.frame = ttk.Frame(parent, style="Surface.TFrame")
        self.symbol = tk.StringVar(master=parent, value="EURUSD")
        self.timeframe = tk.StringVar(master=parent, value="M15 / M5")
        self.timer = None
        self.pending = False
        self.visible = False
        self.last = None
        self.generation = 0

        controls = ttk.Frame(self.frame, style="Surface.TFrame")
        controls.pack(fill=tk.X)
        ttk.Label(controls, text="Ativo", style="Surface.TLabel").pack(side=tk.LEFT)
        self.symbol_input = ttk.Combobox(controls, textvariable=self.symbol, width=14)
        self.symbol_input.pack(side=tk.LEFT, padx=(5, 10))
        self.symbol_input.bind("<Return>", self._changed)
        self.symbol_input.bind("<FocusOut>", self._changed)
        self.symbol_input.bind("<<ComboboxSelected>>", self._changed)
        ttk.Label(controls, text="Maior / menor", style="Surface.TLabel").pack(side=tk.LEFT)
        tf = ttk.Combobox(controls, textvariable=self.timeframe, values=list(_LABELS), state="readonly", width=14)
        tf.pack(side=tk.LEFT, padx=5)
        tf.bind("<<ComboboxSelected>>", self._changed)

        self.status = ttk.Label(self.frame, style="Muted.TLabel", wraplength=410, justify=tk.LEFT)
        self.status.pack(fill=tk.X, pady=(8, 4))
        self.latest = ttk.Label(self.frame, style="Surface.TLabel", wraplength=410, justify=tk.LEFT)
        self.latest.pack(fill=tk.X, pady=(0, 8))
        widget, self.history = scrolled_tree(self.frame, ("Horário do servidor", "Saída", "Entrada", "Recepção"),
                                             (142, 84, 84, 72), height=8, xscroll=True)
        widget.pack(fill=tk.BOTH, expand=True)
        self.frame.bind("<Map>", self._mapped)
        self.frame.bind("<Unmap>", self._unmapped)
        self.frame.bind("<Destroy>", self._unmapped)

    def show(self, enabled):
        if enabled:
            self.frame.pack(fill=tk.BOTH, expand=True, pady=(8, 0))
        else:
            self.frame.pack_forget()

    def _mapped(self, _event):
        self.visible = True
        self.symbol_input.configure(values=sorted(getattr(self.ui, "symbol_series", {})))
        self._changed()

    def _unmapped(self, _event):
        self.visible = False
        self.generation += 1
        self._cancel()

    def _cancel(self):
        if self.timer is not None:
            self.ui.root.after_cancel(self.timer)
            self.timer = None

    def _changed(self, _event=None):
        self.generation += 1
        self._cancel()
        self._render({"message": "Aguardando barras M1 do terminal…"})
        if self.visible:
            self._poll()

    def _poll(self):
        self.timer = None
        if not self.visible or self.pending:
            return
        symbol = self.symbol.get().strip()
        if not symbol:
            self._render({"message": "Informe o símbolo conforme aparece no MT5."})
            return
        timeframe = _LABELS[self.timeframe.get()]
        request = self.generation
        connector = getattr(self.ui.app, "mt5_connector", None)
        self.pending = True

        def read():
            try:
                result = poll_connector(self.monitor, connector, symbol, timeframe)
            except (OSError, RuntimeError, ValueError):
                result = {"message": "Leitura indisponível. Confira o símbolo e a conexão do MT5."}
            self.ui.call_in_ui(self._received, request, result)

        Thread(target=read, name="mt5-super-atr-signals", daemon=True).start()

    def _received(self, request, result):
        self.pending = False
        if not self.visible:
            return
        if request == self.generation:
            self._render(result)
        self.timer = self.ui.root.after(1000 if request == self.generation else 1, self._poll)

    def _render(self, result):
        if result == self.last:
            return
        self.last = result
        self.history.delete(*self.history.get_children())
        self.latest.configure(text="", style="Surface.TLabel")
        if result.get("state") != "ok":
            self.status.configure(text=result["message"])
            return
        stamp = result["last_complete_at"].replace("T", " ")
        self.status.configure(text=result["message"] or f"Última M1 fechada às {stamp} · relógio do servidor.")
        events = result["events"]
        if not events:
            self.latest.configure(text="Aguardando cruzamento.")
        else:
            event = events[0]
            note = "Observado ao vivo" if event["live"] else "Histórico do terminal"
            exit_text = f" · Saída da {event['exit']}" if event["exit"] else ""
            self.latest.configure(text=f"Posição sinalizada · {event['entry']}\n{note}{exit_text}",
                                  style="Good.TLabel" if event["entry"] == "compra" else "Bad.TLabel")
        for event in events:
            entry = "▲ Compra" if event["entry"] == "compra" else "▼ Venda"
            exit_text = f"Encerrar {event['exit']}" if event["exit"] else "—"
            self.history.insert("", tk.END, values=(event["at"].replace("T", " "), exit_text,
                                                     entry, "Ao vivo" if event["live"] else "Histórico"))
