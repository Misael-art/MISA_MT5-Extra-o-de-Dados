import logging
import time
import traceback
import pandas as pd
from threading import Thread, Lock
from typing import Optional # Adicionado
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

# Importar componentes necessários (ajustar caminhos se necessário)
from .mt5_connector import MT5Connector
from .database_manager import DatabaseManager
from .indicator_calculator import IndicatorCalculator
from .external_data_source import ExternalDataSource # Adicionado
from . import timeframes as mt5  # constantes TIMEFRAME_* sem depender do pacote MetaTrader5
from . import data_quality

log = logging.getLogger(__name__)

# Barras anteriores ao bloco usadas para aquecer indicadores com janela/média exponencial.
# 500 barras deixam a diferença de RSI/MACD em relação ao período inteiro abaixo de 1e-9.
WARMUP_BARS = 500
OHLCV_COLUMNS = ['time', 'open', 'high', 'low', 'close', 'tick_volume', 'spread', 'real_volume']

# Minutos por barra, indexado pelo valor da constante TIMEFRAME_*
TIMEFRAME_MINUTES = mt5.MINUTES

class HistoricalExtractor:
    """
    Responsável pela extração robusta e eficiente de dados históricos do MT5.
    Implementa extração em blocos, retries com backoff e paralelização.
    """
    def __init__(self, connector: MT5Connector, db_manager: DatabaseManager, indicator_calculator: IndicatorCalculator,
                 external_source: Optional[ExternalDataSource] = None,
                 chunk_config: Optional[dict] = None, # Adicionado chunk_config
                 session: tuple = ("09:00", "18:30")):
        """
        Inicializa o extrator histórico.

        Args:
            connector: Instância de MT5Connector.
            db_manager: Instância de DatabaseManager.
            indicator_calculator: Instância de IndicatorCalculator.
            external_source (Optional[ExternalDataSource]): Instância opcional de uma fonte de dados externa para fallback M1.
            chunk_config (Optional[dict]): Dicionário com configuração de chunking (ex: {'m1': 30, 'm5_m15': 90, 'default': 365}).
        """
        self.connector = connector
        self.db_manager = db_manager
        self.indicator_calculator = indicator_calculator
        self.external_source = external_source
        # Define um chunk_config padrão se não for fornecido
        self.chunk_config = chunk_config or {'m1': 30, 'm5_m15': 90, 'default': 365}
        # Horário do pregão (HH:MM, HH:MM) usado como fallback quando o símbolo não tem sessão própria
        self.session = session
        self.extraction_running = False
        self.cancel_requested = False
        self._lock = Lock() # Para controle de estado thread-safe
        # Gestão de recursos (T15.9): função que devolve o motivo para NÃO gravar (disco ou base no limite) ou None
        self.write_guard = None

    def session_for(self, symbol):
        """Sessão gravada do símbolo, ou o fallback de [APP] passado ao extrator."""
        from mt5_extracao import instrument_dossier
        return instrument_dossier.session_window(self.db_manager, symbol, self.session)

    def cancel_extraction(self):
        """Sinaliza o cancelamento da extração em andamento."""
        with self._lock:
            if self.extraction_running:
                log.info("Solicitação de cancelamento da extração histórica recebida.")
                self.cancel_requested = True

    def extract_data(self, symbols: list, timeframe_val: int, timeframe_name: str,
                     start_date: datetime, end_date: datetime,
                     include_indicators: bool, overwrite: bool,
                     max_workers: int = 4, # Número de workers paralelos
                     update_progress_callback=None, finished_callback=None,
                     start_dates: Optional[dict] = None, recover_failed: bool = False):
        """
        Inicia a extração de dados históricos em uma thread separada.

        Args:
            symbols: Lista de símbolos para extrair.
            timeframe_val: Valor do timeframe MT5 (ex: mt5.TIMEFRAME_H1).
            timeframe_name: Nome descritivo do timeframe (ex: "1_hora").
            start_date: Data inicial da extração.
            end_date: Data final da extração.
            include_indicators: Se True, calcula indicadores técnicos.
            overwrite: Se True, deleta dados existentes antes de salvar.
            max_workers: Número máximo de threads para paralelização por símbolo.
            start_dates: Opcional, {símbolo: data inicial} que substitui start_date por símbolo
                         (usado pela atualização incremental).
            recover_failed: Retoma os blocos falhos registrados antes da atualização.
            update_progress_callback: Função chamada para atualizar o progresso (progresso, mensagem).
            finished_callback: Função chamada ao finalizar (sucesso, falha).
        """
        with self._lock:
            if self.extraction_running:
                log.warning("Tentativa de iniciar extração histórica já em andamento.")
                return
            self.extraction_running = True
            self.cancel_requested = False

        log.info(f"Iniciando extração histórica para {len(symbols)} símbolos com {max_workers} workers...")
        log.info(f"Período: {start_date} a {end_date}, Timeframe: {timeframe_name}, Indicadores: {include_indicators}, Sobrescrever: {overwrite}")

        # Iniciar a thread principal de extração
        extraction_thread = Thread(target=self._run_extraction,
                                   args=(symbols, timeframe_val, timeframe_name, start_date, end_date,
                                         include_indicators, overwrite, max_workers,
                                         update_progress_callback, finished_callback, start_dates, recover_failed))
        extraction_thread.daemon = True
        extraction_thread.start()

    def _run_extraction(self, symbols: list, timeframe_val: int, timeframe_name: str,
                        start_date: datetime, end_date: datetime,
                        include_indicators: bool, overwrite: bool, max_workers: int,
                        update_progress_callback=None, finished_callback=None, start_dates=None, recover_failed=False):
        """Lógica principal da extração executada na thread."""
        total_symbols = len(symbols)
        successful_symbols = 0
        failed_symbols = 0
        results = {} # Armazena o resultado por símbolo (sucesso/falha/cancelado)

        try:
            # Usar ThreadPoolExecutor para paralelizar por símbolo
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                process = self._process_update_symbol if recover_failed else self._process_symbol
                futures = {executor.submit(process, symbol, timeframe_val, timeframe_name,
                                           (start_dates or {}).get(symbol, start_date), end_date,
                                           include_indicators, overwrite): symbol
                           for symbol in symbols}

                processed_count = 0
                for future in as_completed(futures):
                    symbol = futures[future]
                    processed_count += 1
                    progress = (processed_count / total_symbols) * 100

                    if self.cancel_requested:
                        log.info(f"Cancelamento detectado durante processamento de {symbol}. Tentando cancelar futuros...")
                        # Tentar cancelar futuros restantes (pode não funcionar se já iniciaram)
                        for f in futures:
                            if not f.done():
                                f.cancel()
                        results[symbol] = "cancelado" # Marca o atual como cancelado se ainda não terminou
                        # Os que já terminaram terão seu resultado preservado
                        continue # Pula para o próximo futuro concluído

                    try:
                        success = future.result() # Obtém o resultado (True/False)
                        if success:
                            successful_symbols += 1
                            results[symbol] = "sucesso"
                            message = f"Sucesso: {symbol} ({processed_count}/{total_symbols})"
                        else:
                            failed_symbols += 1
                            results[symbol] = "falha"
                            message = f"Falha: {symbol} ({processed_count}/{total_symbols})"
                        log.info(message)
                        if update_progress_callback:
                            update_progress_callback(progress, message)
                    except Exception as exc:
                        failed_symbols += 1
                        results[symbol] = "erro"
                        message = f"Erro ao processar {symbol}: {exc} ({processed_count}/{total_symbols})"
                        log.error(message)
                        log.debug(traceback.format_exc())
                        if update_progress_callback:
                            update_progress_callback(progress, message)

        except Exception as e:
            log.error(f"Erro inesperado no pool de extração: {e}")
            log.debug(traceback.format_exc())
            # Marcar todos os símbolos restantes como falha em caso de erro no pool
            failed_symbols = total_symbols - successful_symbols

        finally:
            # Contabilizar cancelados se houver
            canceled_symbols = sum(1 for res in results.values() if res == "cancelado")
            # Ajustar contagem de falhas se houve cancelamento
            if canceled_symbols > 0:
                 failed_symbols = total_symbols - successful_symbols - canceled_symbols

            final_message = f"Extração concluída. Sucesso: {successful_symbols}, Falhas: {failed_symbols}, Cancelados: {canceled_symbols}"
            log.info(final_message)
            if update_progress_callback:
                update_progress_callback(100, final_message)
            if finished_callback:
                finished_callback(successful_symbols, failed_symbols, canceled_symbols)

            with self._lock:
                self.extraction_running = False
                self.cancel_requested = False # Resetar estado

    def update_symbols(self, symbols: list, timeframe_val: int, timeframe_name: str,
                       include_indicators: bool, default_days: int = 30, max_workers: int = 4,
                       update_progress_callback=None, finished_callback=None, now: Optional[datetime] = None):
        """
        Atualização incremental: busca, para cada símbolo, só o que falta desde o último registro
        salvo até agora (sobreposição de 1 barra, resolvida pelo upsert), retomando também
        os blocos falhos registrados. Símbolos sem dados
        começam `default_days` dias atrás. Roda em segundo plano, como extract_data.

        Returns:
            dict: {símbolo: data inicial usada}
        """
        if now is None:
            # "Agora" no relógio do servidor (eixo do MT5, BD03–05); sem tick informado, o legado do computador.
            server_now = getattr(self.connector, "server_now", None)
            now = (server_now(symbols) if callable(server_now) else None) or datetime.now()
        bar = timedelta(minutes=TIMEFRAME_MINUTES.get(timeframe_val, 1))
        start_dates = {}
        for symbol in symbols:
            table_name = self.db_manager.get_table_name_for_symbol(symbol, timeframe_name)
            last = self.db_manager.get_last_timestamp(table_name)
            start_dates[symbol] = (last - bar) if last is not None else now - timedelta(days=default_days)
            log.info(f"[{symbol}] Atualização a partir de {start_dates[symbol]} (último registro: {last}).")
        self.extract_data(symbols, timeframe_val, timeframe_name,
                          start_date=min(start_dates.values()) if start_dates else now,
                          end_date=now, include_indicators=include_indicators, overwrite=False,
                          max_workers=max_workers, update_progress_callback=update_progress_callback,
                          finished_callback=finished_callback, start_dates=start_dates, recover_failed=True)
        return start_dates

    def _process_update_symbol(self, symbol, timeframe_val, timeframe_name,
                               start_date, end_date, include_indicators, overwrite):
        """Recupera os blocos falhos antes da cauda incremental, sem refazer os confirmados."""
        table_name = self.db_manager.get_table_name_for_symbol(symbol, timeframe_name)
        recovered = True
        for block_start, block_end in self.db_manager.failed_blocks(table_name, end_date):
            if self.cancel_requested:
                return False
            log.info(f"[{symbol}] Retomando bloco pendente de {block_start} a {block_end}.")
            ok = self._process_symbol(symbol, timeframe_val, timeframe_name,
                                      block_start, block_end, include_indicators, False)
            recovered = ok and recovered
        if self.cancel_requested:
            return False
        tail_ok = self._process_symbol(symbol, timeframe_val, timeframe_name,
                                       start_date, end_date, include_indicators, overwrite)
        return tail_ok and recovered

    def _process_symbol(self, symbol: str, timeframe_val: int, timeframe_name: str,
                        start_date: datetime, end_date: datetime,
                        include_indicators: bool, overwrite: bool) -> bool:
        """
        Processa a extração de dados para um único símbolo, incluindo blocos e retries.

        Returns:
            bool: True se a extração para este símbolo foi bem-sucedida, False caso contrário.
        """
        log.info(f"Iniciando processamento para {symbol}...")

        # 1. Lógica de Sobrescrita (Overwrite) - Chamada ANTES de buscar blocos
        if overwrite:
            try:
                # Obter o nome normalizado da tabela
                table_name = self.db_manager.get_table_name_for_symbol(symbol, timeframe_name)
                log.info(f"[{symbol}] Opção 'Sobrescrever' ativa. Deletando dados existentes da tabela '{table_name}' entre {start_date.date()} e {end_date.date()}...")
                
                # Chamar o método para deletar os dados no período
                delete_success = self.db_manager.delete_data_periodo(table_name, start_date, end_date)
                
                if not delete_success:
                    # Log já é feito dentro de delete_data_periodo em caso de erro SQL
                    log.warning(f"[{symbol}] Falha ao deletar dados antigos da tabela '{table_name}'. A extração continuará, mas pode haver duplicatas.")
                    # Não retorna False aqui para permitir que a extração continue mesmo se a deleção falhar
            except Exception as del_err:
                log.error(f"[{symbol}] Erro inesperado durante a operação de sobrescrita (delete): {del_err}")
                log.debug(traceback.format_exc())
                # Considerar se a extração deve parar aqui. Por ora, continua.

        # 2. Lógica de Extração em Blocos (Chunking Dinâmico)
        # Define o tamanho do bloco com base no timeframe e na configuração
        if timeframe_val == mt5.TIMEFRAME_M1:
            chunk_days = self.chunk_config.get('m1', 30) # Padrão 30 dias para M1
        elif timeframe_val in [mt5.TIMEFRAME_M5, mt5.TIMEFRAME_M15]:
            chunk_days = self.chunk_config.get('m5_m15', 90) # Padrão 90 dias para M5/M15
        else:
            chunk_days = self.chunk_config.get('default', 365) # Padrão 365 dias para outros

        block_delta = timedelta(days=chunk_days)
        log.info(f"[{symbol}] Usando blocos de {chunk_days} dias para timeframe {timeframe_name}.")
        current_start = start_date
        table_name = self.db_manager.get_table_name_for_symbol(symbol, timeframe_name)
        # Retomada: blocos já concluídos em execuções anteriores são pulados (exceto ao sobrescrever)
        done_blocks = set() if overwrite else self.db_manager.completed_blocks(table_name)
        failed_blocks = 0
        total_rows = 0

        while current_start < end_date:
            if self.cancel_requested:
                log.info(f"[{symbol}] Cancelamento solicitado durante processamento de blocos.")
                return False # Indica falha devido ao cancelamento

            # Os limites dos blocos são determinísticos (necessário para a retomada funcionar)
            block_end = min(current_start + block_delta, end_date)
            if (current_start, block_end) in done_blocks:
                log.info(f"[{symbol}] Bloco {current_start} a {block_end} já extraído anteriormente; pulando.")
                current_start = block_end + timedelta(seconds=1)
                continue
            log.debug(f"[{symbol}] Processando bloco: {current_start.date()} a {block_end.date()}")
            source = 'mt5'

            # 3. Lógica de Retry com Backoff para buscar o bloco
            max_retries = 3
            retry_delay = 1 # segundos iniciais
            block_df = None

            for attempt in range(max_retries):
                 if self.cancel_requested: return False # Verifica cancelamento antes de cada tentativa

                 try:
                     # copy_rates_range para todos os timeframes (inclusive M1): traz
                     # somente as barras do bloco e respeita o limite "Max bars in chart".
                     block_df = self.connector.get_historical_data(
                         symbol,
                         timeframe_val,
                         start_dt=current_start,
                         end_dt=block_end,
                         bars=None
                     )

                     if block_df is not None: # Pode retornar DataFrame vazio se não houver dados, o que não é erro
                         log.debug(f"[{symbol}] Bloco {current_start.date()}-{block_end.date()} obtido com {len(block_df)} barras.")
                         break # Sucesso, sai do loop de retry
                     else:
                         # Se retornou None, é um erro na API/Conexão
                         error = self.connector.last_error()
                         log.warning(f"[{symbol}] Tentativa {attempt+1}/{max_retries}: Falha ao obter bloco {current_start.date()}-{block_end.date()}. Erro MT5: {error}")

                 except Exception as e:
                     log.warning(f"[{symbol}] Tentativa {attempt+1}/{max_retries}: Exceção ao obter bloco {current_start.date()}-{block_end.date()}: {e}")
                     log.debug(traceback.format_exc())

                 # Espera antes da próxima tentativa (backoff exponencial simples)
                 if attempt < max_retries - 1:
                     log.info(f"[{symbol}] Aguardando {retry_delay}s antes da próxima tentativa...")
                     time.sleep(retry_delay)
                     retry_delay *= 2 # Dobra o tempo de espera

            # Verifica se o bloco foi obtido com sucesso após retries via MT5
            if block_df is None:
                log.warning(f"[{symbol}] Falha ao obter bloco {current_start.date()}-{block_end.date()} via MT5 após {max_retries} tentativas.") # Mudado para warning

                # --- INÍCIO: LÓGICA DE FALLBACK PARA M1 ---
                if timeframe_val == mt5.TIMEFRAME_M1 and self.external_source and self.external_source.is_configured():
                    log.info(f"[{symbol}] Tentando fallback com fonte externa ({self.external_source.__class__.__name__}) para o bloco M1 {current_start.date()}-{block_end.date()}...")
                    try:
                        external_block_df = self.external_source.get_historical_m1_data(symbol, current_start, block_end)
                        if external_block_df is not None:
                            # Validação básica das colunas esperadas (ajustar se necessário)
                            expected_cols = {'time', 'open', 'high', 'low', 'close', 'real_volume'}
                            if expected_cols.issubset(external_block_df.columns):
                                log.info(f"[{symbol}] Fallback bem-sucedido! Obtido {len(external_block_df)} barras M1 da fonte externa.")
                                block_df = external_block_df # Usa os dados do fallback
                                source = self.external_source.__class__.__name__
                            else:
                                log.warning(f"[{symbol}] Fonte externa ({self.external_source.__class__.__name__}) retornou dados M1, mas colunas esperadas ({expected_cols}) não encontradas. Ignorando fallback.")
                                block_df = None # Garante que block_df permaneça None
                        else:
                            log.warning(f"[{symbol}] Fonte externa ({self.external_source.__class__.__name__}) não retornou dados (None) para o bloco M1.")
                            # block_df continua None
                    except Exception as ext_err:
                        log.error(f"[{symbol}] Erro ao tentar buscar dados M1 da fonte externa ({self.external_source.__class__.__name__}): {ext_err}")
                        log.debug(traceback.format_exc())
                        # block_df continua None
                # --- FIM: LÓGICA DE FALLBACK PARA M1 ---

                # Se ainda for None após tentativa de fallback (ou se não era M1/sem fallback), marca falha definitiva
                if block_df is None:
                    log.error(f"[{symbol}] Falha definitiva ao obter bloco {current_start.date()}-{block_end.date()}. Seguindo para o próximo bloco.")
                    self.db_manager.record_block(table_name, current_start, block_end, 0, 'failed', source)
                    failed_blocks += 1
                    current_start = block_end + timedelta(seconds=1)
                    continue

            # 4. Salva o bloco imediatamente (memória constante; uma falha não perde os blocos anteriores)
            # O recebimento é o instante em que este processo obteve o bloco; retomadas não regravam
            # blocos concluídos, então não criam nova antiguidade para eles.
            received_at = datetime.now(timezone.utc)
            from mt5_extracao.analytics import data_eligibility
            provider = self.connector if source == 'mt5' else self.external_source
            if source == 'mt5':
                describe = getattr(self.connector, "data_source", None)
                block_source = describe() if callable(describe) else None
            else:
                block_source = {"provider": source, "derivation": "fallback_m1"}
            saved_rows, quality = self._save_block(symbol, timeframe_name, table_name, block_df, current_start,
                                                   include_indicators, timeframe_val,
                                                   origin=data_eligibility.provider_origin(provider, symbol),
                                                   received_at=received_at, source=block_source)
            if saved_rows is None:
                self.db_manager.record_block(table_name, current_start, block_end, 0, 'failed', source)
                failed_blocks += 1
            else:
                status = 'ok' if saved_rows else 'empty'
                self.db_manager.record_block(table_name, current_start, block_end, saved_rows, status, source,
                                             quality=quality)
                total_rows += saved_rows

            # Avança para o próximo bloco
            # Adiciona 1 segundo para evitar sobreposição exata se MT5 incluir a data final
            current_start = block_end + timedelta(seconds=1)

        if failed_blocks:
            log.error(f"[{symbol}] Extração concluída com {failed_blocks} bloco(s) com falha; {total_rows} barras salvas. "
                      f"Execute novamente para tentar só os blocos que faltam.")
            return False
        log.info(f"[{symbol}] Extração concluída: {total_rows} barras salvas.")
        return True

    def _save_block(self, symbol, timeframe_name, table_name, block_df, block_start, include_indicators,
                    timeframe_val=None, *, origin="unknown", received_at=None, source=None):
        """
        Calcula indicadores (com aquecimento a partir das barras já salvas), verifica a qualidade e grava o bloco.

        Returns:
            (int | None, dict | None): barras gravadas (0 se o bloco estava vazio; None em caso de falha)
            e o relatório de qualidade (mt5_extracao.data_quality).
        """
        if block_df is None or block_df.empty:
            return 0, None
        df = block_df.drop_duplicates(subset=['time'], keep='first').sort_values(by='time').reset_index(drop=True)

        if include_indicators:
            try:
                # Indicadores com janela (RSI, MA, MACD...) precisam das barras anteriores ao bloco
                warmup = self.db_manager.get_rows_before(table_name, block_start, WARMUP_BARS, columns=OHLCV_COLUMNS)
                if warmup is not None and not warmup.empty:
                    combined = pd.concat([warmup, df[[c for c in df.columns if c in OHLCV_COLUMNS]]],
                                         ignore_index=True)
                else:
                    combined = df
                combined = self.indicator_calculator.calculate_technical_indicators(combined)
                # O spread de cada barra vem do próprio MT5 (copy_rates_*); não sobrescrever.
                df = combined[combined['time'] >= block_start].reset_index(drop=True)
            except Exception as ind_err:
                log.error(f"[{symbol}] Erro ao calcular indicadores: {ind_err}. Salvando o bloco sem indicadores.")
                log.debug(traceback.format_exc())

        quality = None
        try:
            quality = data_quality.check_quality(df, TIMEFRAME_MINUTES.get(timeframe_val, 1), *self.session_for(symbol))
            if data_quality.has_problems(quality):
                log.warning(f"[{symbol}] Qualidade do bloco {block_start:%Y-%m-%d}: {data_quality.summarize(quality)}")
            from mt5_extracao.analytics import data_eligibility
            tf = mt5.parse(timeframe_name)
            quality.update(data_eligibility.acquisition(block_df, "bars", origin=origin, symbol=symbol,
                           received_at=datetime.now(timezone.utc).isoformat(), timeframe=tf.name if tf else None))
        except Exception as q_err:
            log.warning(f"[{symbol}] Não foi possível verificar a qualidade do bloco: {q_err}")

        blocked = self.write_guard() if self.write_guard is not None else None
        if blocked:
            log.error(f"[{symbol}] Extração interrompida antes de gravar: {blocked}.")
            self.cancel_requested = True
            return None, quality
        try:
            if self.db_manager.save_ohlcv_data(symbol, timeframe_name, df, received_at=received_at, source=source):
                return len(df), quality
            log.error(f"[{symbol}] Falha ao salvar bloco iniciado em {block_start} (save_ohlcv_data retornou False).")
        except Exception as db_err:
            log.error(f"[{symbol}] Erro ao salvar bloco iniciado em {block_start}: {db_err}")
            log.debug(traceback.format_exc())
        return None, quality
