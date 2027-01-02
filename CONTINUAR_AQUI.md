# Retomar MT5X em um host limpo

## MT5 Plus · Inclinações do AO e do AC

[Regras, comparação e reprodução](docs/estrategias.md#aoac--inclinações) · Preservar as três entradas no mesmo corte. Estudo de desenvolvimento sem aprovação econômica. Repetir em amostra inédita com contrato histórico e comparar o diário do Tester em ambiente autorizado antes de considerar qualquer uso operacional.

## MT5 Plus · Fila de retomada

**[Controle da sessão DEMO](docs/sdk/demo_operacional.md)** · Em ambiente isolado,
comparar o tempo dos recibos do painel e conferir a exposição após o encerramento.
Usar o ensaio seco para validar comandos. Registrar a prova de negociação separadamente.

**[Mesa de negociação](docs/MESA_DE_NEGOCIACAO_PLUS.md)** · Em Operar, testar Mesa SIM e Ampliar mesa
com B3 e Forex. O atalho da mesa pede o ritmo rápido e mantém a boleta fechada. Em Tempos,
conferir a idade da atualização e a duração da leitura separadamente. Com cotação vencida,
verificar a retirada dos preços e o aviso de conexão. Conferir o diário e o replay em SIM.
Em **Ctrl+K → Treino B3 local**, alternar entre WIN e WDO fictícios. Conferir no retorno
o cursor e a carteira de cada cenário, a ausência de chamadas ao terminal e a volta à consulta.
Na consulta, verificar a janela destacada, seu retorno ao abrir a boleta e a solicitação de
mais velas ao recuar sem perder os desenhos nem trocar de fonte.
Ao repetir o ensaio nativo, reservar um terminal DEMO isolado. Os botões SIM não enviam
ordens ao MT5. A qualificação de execução depende dos gates F6–F8.

[Estado da prévia, limites e próxima verificação](docs/ESTADO_MT5_PLUS_BACKTESTS.md). A [revisão de documentação #636](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/636) foi seguida pela correção de [igualdade entre preços e níveis](docs/INTEGRIDADE_BACKTESTS_PLUS.md#igualdade-de-preços-e-níveis-em-contratos-observados). Recalcule os resultados de versões anteriores antes de comparar saídas. A validação técnica local não qualifica uma estratégia para operação.

**[Ambiente numérico de uma revisão](docs/INTEGRIDADE_BACKTESTS_PLUS.md#ambiente-numérico-de-uma-revisão)** · Após a [revisão #639](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/639), o ambiente do Python e das bibliotecas numéricas passou a integrar a revisão e a retomada. O aplicativo bloqueia a continuação de uma fila com versões diferentes ou sem registro de ambiente. Refaça a revisão com as versões em uso.

**[Identidade dos itens pendentes na retomada](docs/INTEGRIDADE_BACKTESTS_PLUS.md#identidade-dos-itens-pendentes-na-retomada)** · Após a [revisão #640](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/640), ao retomar uma fila interrompida, os itens concluídos e as reservas conservam seus identificadores. Os ainda não iniciados seguem a opção de reaproveitamento da revisão e exigem correspondência na série congelada.

**[Resultado por posição após custos](docs/INTEGRIDADE_BACKTESTS_PLUS.md#resultado-por-posição-após-custos)** · Após a [revisão #641](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/641), a apuração passou a distinguir empates de resultados pequenos com sinal. O próximo lote considera o saldo decimal. Refaça os testes antes de comparar presets.

**Integridade dos backtests.** Acompanhar o [quadro](docs/PLANO_DE_TRABALHO.md#plus-integridade) e as [provas por etapa](docs/INTEGRIDADE_BACKTESTS_PLUS.md) a partir de UX-13. Repetir em base de QA separada, com o launcher do Plus. Preservar o histórico anterior como diagnóstico. Conferir a janela, a origem, o perfil financeiro e a identidade da execução antes de usar evidências. Não habilitar negociação na prévia. Em P1, comparar a referência com uma mudança por vez. Verificar no livro os vetos e o recibo de execução antes de avaliar uma revisão candidata. Na confirmação, conferir os vereditos pelo ID do ensaio. Uma abertura interrompida consome a janela. Não reclassificar histórico visto como reserva. Para conferir o preset, exportar e reimportar a revisão pelo livro. Exigir dois passes exclusivos do Tester DEMO e aprovação do protocolo exato antes de salvar um Manual verificado.

**P1 · Vigência documentada de contrato** Em Dados e Backtests, selecione um único ativo. Conferir o arquivo não altera o histórico. A confirmação registra o boletim com fuso, conhecimento e vigência separados. A fonte precisa ser verificada pelo responsável.

**P1 · Histórico de ticks** No modo de extração em Dados, selecione um ativo por vez, confira o período preenchido e confirme o espaço para a fita. A coleta não é automática.

**P1 · Comparar modos nas mesmas entradas** Use o livro do backtest ou Performance. Conferir o controle antes de interpretar qualquer alternativa.

**P1 · Conferência das barras montadas** Revisar lote recalcula os blocos de origem. Em caso de divergência, abra a série em Dados e repare da origem para o destino.

**P2 · Campanha e carteira histórica** Abra Laboratório → Validar e comparar → Campanhas → Histórico nativo. As verificações de leitura identificam os passes que precisam de atenção e conciliam os cenários com artefatos preservados. Nenhuma repetição automática de teste.

**P2 · Grade e validação em grupo** No lote, inclua os eixos declarados pelos robôs. No livro, mantenha uma alternativa ou congele um conjunto antes de abrir a confirmação. A reserva continua com um acesso único para a seleção inteira.

**P2 · Grade de cotação por janela** O lote confere as aberturas da série no período solicitado. O histórico de contrato aceita a semana de cotação, as pausas e as exceções documentadas.

**P2 · Carteira por ativo e tempo** Abra o livro de um participante da grade e confira as origens em Compor Ultra. A composição verifica os participantes e reconta as entradas autorizadas com e sem cada um deles, sem ativar nada.

**P2 · Ultra no Tester DEMO** No livro da carteira, prepare a fita e o arquivo do Expert. Cada passe em DEMO exige confirmação. Uma tentativa consumida só admite releitura dos arquivos após o encerramento do processo.

**P3 · Tempos, livro e retomada de lotes** No lote, abra Desempenho da última tentativa. Confira no monitor a latência durante a execução e use Em curso para localizar a página do trabalho atual.

**P3 · Relógio da grade simulada** O teste da grade simulada separa a mudança de preço da mudança de minuto.

**P3 · Revisão inicial e retomada explícita do lote Python** As datas aparecem antes de marcar as séries. Em Backtests, consulte Revisar retomada do lote quando o último lote ficou interrompido ou falhou. Confira o limite e os identificadores antes de continuar.

**P3 · Catálogo completo de condições** Em Compor Ultra, confira as revisões disponíveis e reúna o catálogo completo do grupo. Para o Tester, a seleção de risco é separada e limitada a 32 participantes.

**P3 · Gatilhos com orçamento compartilhado** Em Compor Ultra, abra o catálogo e projete o grupo de entradas compatíveis. O resultado, o conflito e o risco são medidos por responsável.

**P3 · Conferência dos pareceres em grupo** A composição confere cada participante da reserva e repete a leitura dos pareceres ao encerrar. Uma decisão alterada invalida a carteira.

**P3 · Conferência dos ciclos antes de gravar** As trajetórias continuam no livro original. Consulte a análise para ver o tempo e os extremos monetários observados de cada operação.

**P3 · Período entre as telas da base** Confira a data na tela de origem antes de ir ao gráfico, estudo, exportação, montagem e revisão.

**P3 · Interrupção e retomada em Dados** Volte a Dados para conferir a última bateria das séries marcadas. Confira o que poderá ser retomado e o que o livro preserva.

**P3 · Motivos de exclusão na revisão** Em Dados ou Backtests, confira os vetos por motivo principal antes de confirmar a fila.

**P3 · Fonte e histórico da matriz** Na Matriz de resultados, confira a série que alimenta cada robô. Clique em um ensaio para ver a ficha e consultar as variantes gravadas.

**P3 · Leitura do catálogo e fichas de robô** No detalhe de Robôs, confira as últimas 20 execuções e a identificação de estudo ou plano. Para ensaios anteriores, use a matriz.

**P3 · Indicação da evidência no histórico** Consulte as premissas de cada execução na matriz, no livro e em Dados. Uma atualização do contrato conserva a classificação do histórico.

**P3 · Suíte completa em processos sucessivos** Para conferir a coleta integral e a cobertura, use python scripts/pytest_ci.py no ambiente de desenvolvimento.

**P3 · Leitura da qualidade histórica** Os históricos das duas linhas são conferidos conforme a versão em que foram gravados. Um contrato ausente continua marcado como ausente.

**P3 · Campos do livro de operações** Os livros anteriores a duas ampliações da tabela podem ser consultados quando os novos campos estão nulos e os dados de origem conferem. A tela indica os limites dessa leitura.

**P3 · Paginação e integridade na consulta do livro** Se os lançamentos ou as referências mudarem ao paginar, use Conferir livro novamente. O resumo anterior fica fora da tela até a nova conferência.

### Experiência do Plus · registro de 20/12/2026

O agente designado pelo proprietário deve ler o [roadmap](docs/ROADMAP.md#mt5-plus-ux),
o [prompt de implementação e validação](docs/repasse/PROMPT_MT5_PLUS_UX.md)
e o [quadro de acompanhamento](docs/PLANO_DE_TRABALHO.md#mt5-plus-ux). A referência da auditoria é a prévia do PR #590,
`29c0583b1c49`. A execução parte de `cf22addb4252` (#591), com o mesmo código da prévia. Consultar a situação dos 54 casos no painel privado e a trilha de cada incremento no [repasse](docs/continuidade.md#experiencia-plus). Preservar a base histórica e as pendências por ambiente.

**Última frente UX** · UX-13 · [PR da UX-13](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pulls?q=is%3Apr+head%3Atarefa%2Fmt5-plus-ux-13-retomada) · `b186b61430dc`. Eventos: espaço anterior 478 px, tabela 604 px; depois 1000/1000 px no mesmo viewport e sem rolagem horizontal. Duas fotografias geradas e primeira identificada pelo SHA integral, documento HTML conciliado pelo digest, sem regenerar. Livro vazio sem Relatório ou Comparar modos habilitados. Importação legada de uma operação parcial +5,00 mantém relatório de saída, bloqueia comparação; execução sem série é recusada e run Python completo habilita somente modos compatíveis. Conferir a pilha de revisão, os gates e a prévia elegível.

### Trabalhos em revisão

**F9 · MP-PAR-04 · App e QA sobre #589.** [Retomada individual](docs/PLANO_DE_TRABALHO.md#retomada-individual). Conferir o histórico de Backtests após fechar o Plus durante uma estratégia ou um robô Python. Validar o mesmo identificador, a revisão congelada, a pausa explícita e a reconexão sem duplicação. Manter os aceites por ambiente e conferir CI e prévia do SHA.

**F9 · MP-PAR-04 · App e QA sobre #588.** [Controles e recuperação](docs/PLANO_DE_TRABALHO.md#controles-backtests). Repetir os testes de controle e falha do proprietário do plano em ambiente privado. Conferir em janela real a pausa do H1 sem pausar o M5 e a retomada sem duplicar resultados. Verificar CI, migração aditiva e a instalação antes de usar.

**F9 · LAB-MULTI · App e QA sobre #587.** [Carteiras Ultra](docs/PLANO_DE_TRABALHO.md#livros-ultra). Reabrir o relatório de campanha, conferir as chaves aceitas e as ocorrências do Pilar. A comparação opcional usa livros anteriores à reserva, sem nova seleção pelo resultado da reserva. Falta gerar a comparação pelo serviço integrado e validar os limites nativos antes de qualquer implantação.

**F9 · MP-PAR-04 · App e QA sobre #586.** [Monitor](docs/PLANO_DE_TRABALHO.md#monitor-backtests) em Backtests, Robôs, Campanha e Minha base. Revalidar fila e retomada com recibos, falhas e eventos controlados. Prova visual Linux em duas larguras. Acompanhar CI e manter a qualificação do Tester nativo separada.

**F9 · App e QA sobre #585.** [Auditoria Ultra](docs/PLANO_DE_TRABALHO.md#auditoria-ultra). Importar relatório de campanha e recibo conciliado. Repetir a comparação das alternativas preservadas, os custos por ciclo e a verificação dos parâmetros. Falta validar uma nova combinação no Tester antes de mudar qualquer carteira executável.

**MP-PLN-08/09 · Base #584 · App e QA.** [Gráfico ao vivo em SIM e tela privada](docs/PLANO_DE_TRABALHO.md#mercado-sim). Repetir as provas de bid e ask, cotação vencida, identidade e visualização. Provas de B3 com fonte nativa, Windows físico e paridade MQL5 permanecem separadas. Sem envio de ordens.

**MP-PLN-08/09 · App e QA · base #583.** [Operar em replay](docs/PLANO_DE_TRABALHO.md#grades-sim).
Em Linux, sete percursos de SIM em janela visível com fita diária de ação da B3 e fechamentos M1 da base.
Conferir o recibo antes e depois da retomada, inclusive quando o salto cruza o stop e excede a reserva nominal.
Provas privadas por revisão fora do Git. Continuam pendentes paridade nativa, fila, margem e autorização DEMO.
REAL bloqueada. Sem gerar novos passes.

**F0 · Ciclo de Experts em SIM, base #576.** App e QA acompanham o [roteiro de avanço](docs/ROADMAP.md).
Em Operar, iniciar com reserva, simular perda da confirmação e recuperar o recibo após reiniciar a API de ensaio.
Pausar, simular reinício do anfitrião e conferir a posse em todas as carteiras. Marcar 105 no roteiro comprador v1.
Conferir uma intenção, dois negócios e líquido +3 em Performance, Calendário e Dossiê. Teste de referência
`test_expert_from_lost_confirmation_to_frozen_dossier`. Repetir no Windows e conferir CI, manifesto e versão do atalho por SHA.
Manter execução nativa e REAL bloqueadas.

**Corte anterior de 15/12.** Leia o [parecer e o arquivo do Tkinter](docs/repasse/MT5_PLUS_PARECER_20261215.md).
A evolução da interface anterior está congelada. Conservar comparação, retorno e testes de serviços comuns até D9.
O atalho foi conferido em #574. O monitor de SIM em #575 aguarda a prova em janela visível e o CI do próprio SHA.
O trabalho posterior preservado em outra branch não faz parte da prévia.

A matriz desta composição tem 195 de 551 ações verdes, com rota, tela e
referência de evidência para cada uma. Os critérios de novos recursos e
os aceites de ambiente seguem o [registro da especificação][spec-plus].
Os 356 pendentes concentram-se em F9 (287) e F2 (47), além de F8/F9
(15), F4 (6) e F6 (1).

O inventário duplo encontrou 425 IDs no Plus e 549 no Extração
`760f466e6519`. Entraram como pendentes as ações `laboratory ultra-compare`,
`ultra-inspect` e `ultra-replay`. O comando
`python -m mt5_extracao.api.parity --legacy-root CAMINHO_DA_REVISAO --audit`
verifica a união e as referências a testes. As seis ações verdes sem
origem nesta composição do Plus têm origem no Extração. O relatório
aponta também 37 ações verdes cujo recibo não identifica um teste pelo
nome. A comprovação desses percursos permanece separada da contagem.

A equipe do App conduz as verificações desta fila. Os aceites nativos de
operação dependem dos responsáveis por Safety e pelo executor. O proprietário
mantém a decisão sobre a ativação REAL. Consultar os jobs do SHA em avaliação.

| Frente | Estado e próximo aceite |
|---|---|
| F0 · Simulação | Em #556, `2d8fcba28212`, Linux, SQLite e Brave visível com 264 testes, incluindo 40 jornadas. Repetir `test_named_simulation_wallet_capital_magic_and_archived_receipts` e o percurso de perda de confirmação. Em #557, `54e5869425d1`, 237 testes com 11 jornadas, incluindo conflito entre abas na edição dos rótulos. Atalho conferido com base isolada em cada entrega. Falta validar o CI e a integração. |
| F4 · Fatos | #499 e #500 passaram nos seis trabalhos de CI. Na composição de #556, conferir revisão vencida, 260 ordens e perda de recibo do terminal em `test_mt5_plus_facts_browser.py`. Repetir a divergência recorrente em `test_superseded_content_starts_a_new_decision_cycle`. Preservar as decisões antigas. |
| F4 · MP-TAG-02 | App sobre 2d8fcba28212. Rótulos por conta, servidor e magic. Conferir concorrência em check_concurrent_magic_labels, duas abas e PostgreSQL separadamente. |
| F0 · Recarga do gráfico | App sobre 54e5869425d1. Repetir test_plan_chart_shows_ordered_levels_risk_and_remaining_on_reload no Ubuntu. Em #547 e #553 o navegador consultava o tema antes de construir o documento. |
| F0 · MP-BOL-06 | App sobre 355c11d4826d. Conferir risco na alteração, mesma revisão antes e depois da reinicialização e cálculo sem capital em test_amend_risk_uses_real_wallet_denominator_and_reopens_the_previous_receipt. |
| F1 · Janela autenticada | App sobre c7ea69be27dd. App e CI Ubuntu. Conferir o documento após a autenticação antes de chamar a primeira rota, inclusive no cenário test_robot_policy_read_only_missing_invalid_and_insufficient. |
| F4 · Calendário | App sobre 3cfea2c492b8. Conferir o contrato sem rótulo em test_calendar_grouping_filters_year_totals_and_day_detail_follow_the_projection e com rótulos em test_magic_names_conflict_in_two_tabs_and_survive_calendar_navigation. |
| F1 · P7 | App sobre 7c6e4d69f588. Confirmar a partida e a recuperação após falha com test_open_plus_without_initializing_the_research_stack e test_browser_recovers_lost_ack_in_new_server_process. P7 integral depende de medição na janela final. |
| F1 · Cadastro de instâncias | App sobre 610cab0c789b. Reproduzir a disputa do job 152480922764. test_instance_port_race_is_serialized exige o conflito de porta e a mesma lista nas duas sessões. Conferir migração e rollback local e no CI PostgreSQL. |
| F0 · MP-ROB-02 a 05 | App sobre 886284e08173. Conferir solicitação e recibo, expiração, pausa, saldo manual e proteção em test_synthetic_expert_stop_keeps_manual_risk_and_recovers_after_restart. Pendente o executor nativo e S6. |
| F0 · MP-ROB-08 | App sobre 69d326f77aa8. Confirmar parada antes da troca e rejeitar recibo antigo em test_stopped_robot_can_change_preset_only_with_new_receipt. Ensaio nativo continua pendente. |
| F0 · MP-ROB-12 | App sobre f4a0504c94cd. Revalidar o risco no pedido e no aceite de início em test_robot_start_rechecks_manual_load_and_limits_on_receipt. Controle agregado nativo depende do Safety e do guardião de carteira. |
| F0 · MP-KIL-01 | App sobre 0de9ce59f108. Em test_isolated_halt_with_app_unloaded_preserves_expert_and_manual_commitments, reabrir o diário bloqueado e encerrar cada efeito separadamente. Pendente o controle nativo. |
| F0 · MP-ROB-15 | App sobre 83b1b537043e. D15 em instância sintética. Verificar disputa em test_last_simulated_deployment_slot_is_atomic_until_confirmed_stop. Falta qualificação de S6. |
| F1 · Compatibilidade Tk | App sobre 906e28501564. Medir o trabalho de geometria e rolagem em test_backtest_context_wraps_inside_actual_viewport_and_remains_scrollable. Manter as provas de Windows e Linux distintas. |
| F1 · Temporizadores Tk | App sobre 65a8c259bf0a. Conferir test_ui_panel_timers, encerramento de Recursos e rolagem de Robôs no Linux e no CI Windows. Preservar o agendamento de terceiros. |
| F2 · Eventos do diário de SIM | App sobre e15ca61b522d. Testar evento recebido antes da resposta e cancelamento em segunda aba em test_pending_socket_event_reads_only_revisions_missing_from_post. Medir separadamente com 1, 5 e 10 roteiros. |
| F5 · Super ATR | App sobre 25b68bc2dda9. Conferir troca de símbolo durante a leitura em test_signal_identity_clears_while_typing_and_reconnects_as_history e comparar as seis grades com M1 sintético. |
| F9 · Bateria de segurança | App sobre 52b752392b29. Conferir troca de relatório e recusa de contexto em test_battery_report_is_not_permission_and_matches_selected_context. |
| F8 · MP-ROB-11 | App sobre 654eaf9f5c9a. Executar test_platform_flags_change_while_robot_review_stays_read_only. A instância principal usa dados do terminal por leitura e a simulação é independente. |
| F0 · MP-ROB-13 | App sobre 3541674a6f6b. Validar test_robot_cards_show_only_simulated_history_and_resume_after_navigation em SIM. Sem qualificação nativa do anfitrião. |
| F1 · Sessão | App sobre 9d872d116507. Conferir test_shutdown_requires_a_session_owner_and_only_schedules_once e test_browser_shutdown_reports_only_the_request_after_confirmation em sessão de ensaio. |
| F10 · Chrome no CI | App sobre 919a1c7dfaf2. Repetir a primeira jornada do job 152531158151 e conferir o diagnóstico de porta incompleta sem divulgar a sessão. O erro de início anterior continua sem causa conclusiva. |
| F0 · MP-KIL-01 em SIM | App sobre 9a13d4fd7c51. Repetir test_sim_emergency_from_another_view_preserves_other_wallet_until_confirmed e test_sim_emergency_keeps_uncertain_receipt_blocked_across_tabs. Controlar as duas carteiras em SIM. Pendente parada nativa por instância. |
| F0 · MP-CHT-T-01..05 | App · gráfico do contrato SIM sobre a emergência global. Compra e venda, cinco entradas, proteção, cancelamento, redução e encerramento. Conferir prévia, revisão concorrente, reinício e conciliação em `test_mt5_plus_chart_trading.py` e `test_mt5_plus_simulation_browser.py`. Primeiro corte 045b557 no PR #581 com 27 testes de serviço e API. Para as parciais, 4 falhas antes e 31 aprovações após a mudança no Linux. Segundo corte ba9785c no Chrome confirmou arraste, reinício, disputa e parciais. Verificar duas regressões na identificação do volume protegido e o teclado da escada. A revisão seguinte permite alterar volume preservando gatilho e prazo. Repetir Chrome no SHA final. Sem execução nativa. |
| F0 · MP-CHT-T, MP-PLN-08 e MP-OCO | App sobre #581. Abrir Operar → Simular neste gráfico. Conferir as amostras de bid/ask, a interrupção da fonte, o replay de fechamentos, a grade com ATR anterior congelado e a pré-configuração de saídas. Repetir test_market_chart_grid_preset_partial_and_reload e test_market_chart_sampled_terminal_slippage_and_disconnect. Sem execução nativa. |
| F0 · Reprodução das grades e do Ultra | App e QA sobre #582. Repetir test_ultra_receipt_select_seek_and_reject e test_harmonic_intervals_floor_without_fills. Conferir recibos completos, custos, ordens recusadas e simultaneidade sem novo backtest. F19-PESQ-16 exige fonte B3 à vista antes do aceite de estoque. Manter REAL bloqueado. |
| F1 · Leitura | Parcial. Aceitar recuperação e frescor por tópico, incluindo ordem de eventos, lacunas e escopo. Medir aquisição → pixel com fonte simulada e Wine para fechar NFR-P1. |
| F2 · Cockpit | Parcial. Navegação e configurações em prévia. Testar contexto de seleção, layout salvo, teclado, leitor de tela e escala nas dimensões do contrato. |
| F3 · Coletor | Parcial. App sobre 90b454e72c69. A conferência de versões por ticket limita o conjunto de trabalho a 900 observações por bloco na mesma transação. Conferir test_bounded_reconciliation_in_postgresql no CI e o pico na releitura integral. Deals e recibo de leitura gravados por conta; correções de tickets já gravados ficam em revisão até decisão. Completar identidade multi-instância, reconciliação, retenção e restauração. O ensaio de 8 h exige duas instâncias qualificadas. |
| F4 · Performance e Calendário | Parcial. App sobre cff922ea2f94. Conferir test_performance_visual_curve_preserves_finances_and_last_exit_per_second e medir resposta com 100 mil negócios, separando aquisição e desenho. App sobre c91260778b01. Validar test_export_rejects_changed_rows_beyond_500_and_reloads e o CSV de todas as operações do filtro. Conferir a recusa antes de consultar o histórico de outra conta e a moeda do recibo após desconexão. Testes test_sync_from_explicit_selection_requires_same_terminal_before_any_read e test_order_pagination_preserves_legacy_rows_and_exact_ticket. Conferir login e ticket acima de 2⁵³ e servidor com separador em duas abas, CSV e Calendário. Testes em test_mt5_plus_facts_browser.py. Qualificar localmente e no CI antes da promoção. D16 exposto em Performance e no detalhe diário. Histórico ambíguo exige conta explícita. Operações incompletas têm motivo e valores ausentes ficam distintos de zero. Comparar custos, parciais e sessões com o relatório DEMO após os P0 aplicáveis e a qualificação de F3. |
| F5 · Gráfico | Parcial. A [mesa de negociação](docs/MESA_DE_NEGOCIACAO_PLUS.md) oferece configurações salvas, grade vinculada, escada, fita, perfil e consulta de livro gravado. Ofertas e marcações do agressor dependem do provedor. A revisão IND-AGGR-01 continua pendente. |
| F6–F8 · Operação | Qualificação depende de F3–F5 e Safety por conta e capacidade. O executor simples precede planos, OCO e implantação de robôs. Qualificar DEMO no Tester e em terminal próprio. |
| F9 · Pesquisa e dados | Parcial. Fechar os percursos Dados → gráfico → estudo com prova canônica. A ação Qualificar depende das evidências nativas do Pilar Operacional (#429–#435). |
| F10 · Qualificação final | Juntar orçamento NFR-P1–P11, migração, recuperação, instaladores e teste Windows físico. Aceites de conta REAL e retirada do Tkinter seguem T8.8 e D9. |

## Histórico por revisão do Plus

Cada linha registra a base da entrega e o teste que permite repetir o aceite.
A primeira seção informa as pendências atuais sobre a revisão da fila.

| Frente | Estado e próximo aceite |
|---|---|
| F0 · Fundação | App em b0ea43ff408c. Linux e Brave, base sintética, seis jornadas em janela. Operar → Boleta de simulação → Performance, Calendário e Dossiê. A API reiniciada exige conferir o recibo incerto. Limite diário de SIM em UTC e reserva preservada. Conferir test_browser_recovers_lost_ack_in_new_server_process. Faltam a prova gráfica sob carga e o estudo até preset na mesma versão. Preservar ADRs e inventário no CI. |
| F0 · Proteção de SIM | App sobre b0ea43ff408c. MP-OCO-06 em simulação local, posição sem saldo pendente. Conferir test_simulated_protection_on_restart_and_frozen_dossier e test_protected_stop_and_target_compete_on_same_revision. Validar separadamente o executor nativo, o Safety e a operação sem UI. |
| F0 · Saída incerta em SIM | App · Sobre eb6fd3bf311c, repetir test_browser_with_unconfirmed_exit_never_resends e conferir saldo, exposição e data da saída após reinício. Sem qualificação de executor nativo. |
| F9 · Inventário do Laboratório | App · Repetir test_angular_study_reopens_past_bar_update. Verificar a barra nova, a identidade do estudo reaberto e o serviço canônico. |
| F2 · Paleta de comandos | App · MP-CMD-01 parcial. Verificar test_palette_search_keyboard_escape_and_period, teclado e foco. Atalhos configuráveis e leitor de tela seguem pendentes. |
| F0 · Alteração e saldo em SIM | App · MP-BOL-06 parcial. Repetir test_amendment_credits_only_the_current_reservation_and_preserves_old_cut e test_amend_partial_entry_cancel_balance_and_two_exits. Conferir reserva, dia UTC e dossiê. Sem execução nativa. |
| F0 · Leitura de resultados do Laboratório | App · Sobre 2652171e5f63. Testar test_light_catalog_and_matrix_keep_ledger_factor_without_loading_curves e as quatro revisões congeladas numa cópia. Conferir relógio, indicadores, divergências e memória. Manter o detalhe pela leitura completa. Em test_angular_study_reopens_past_bar_update, abrir antes de chegar o catálogo e conferir a seleção final. |
| F0 · Integridade do diário | App · MP-AUD-01 parcial. Repetir test_simulation_damaged_journal_never_releases_reserved_risk e test_legacy_simulation_preserves_cut_and_migrates_only_with_a_valid_command. A referência local detecta danos acidentais a partir da primeira gravação nesta versão. |
| Tk · Bateria de robôs | App · Regressão do Windows em #506. Conferir test_battery_replacement_without_resize a 96 e 144 dpi e test_long_persisted_battery_reaches_final_reason_in_small_and_large_windows. Qualificar Windows pelo novo SHA. |
| F3/F9 · Atualização em Dados | App · MP-DAT-02 parcial. Conferir test_incremental_four_series_then_study e test_data_preserves_filter_and_fresh_rows_after_delayed_first_reply. Usar quatro séries sintéticas e depois qualificar cópia do conjunto real com origem confirmada. |
| F0 · Diário por intenção | App · MP-AUD-01 parcial. Conferir test_frozen_simulation_filters_by_intent_and_exports_exact_dossier, revisão anterior, falha de conferência e SHA-256 do resultado. Fonte SIM, sem recibo MT5. |
| F0 · Preços e negócios de SIM | App · App em simulação. Conferir test_sim_price_uses_confirmed_receipts_and_follows_live_revision em duas abas. Mercado ao vivo e gráfico do terminal exigem prova própria. |
| F0 · Duas carteiras em SIM | App · E14-SCOPE-01 parcial. Repetir test_two_portfolios_compete_for_account_limit_without_access_to_other_reservations e test_simulated_wallet_switch_keeps_account_budget_and_scoped_cancel. Pendente em netting, exchange, manual, Experts e terminais. |
| F0 · Integridade da matriz | App · Rodar test_mt5_plus_parity e a auditoria nas duas origens. Conferir as ações sem teste nomeado à parte. A presença da definição não certifica que a jornada passou. |
| F9 · Seleção da campanha | App · Repetir test_campaign_keeps_comparison_and_confirmation_on_the_reviewed_plan com duas campanhas locais, troca de ativo e exportação. Sem Tester. |
| F1 · Retomada de intenções | App · Conferir test_simulation_socket_recovers_omitted_event_without_skipping_cursor, reconexão e eventos 1 a 3 sem salto nem repetição. Somente SIM. |
| Tk · Encerramento | App · Conferir test_destroy_cancels_owned_ui_queue_and_preserves_other_timers e test_destroy_stops_busy_indicator_with_work_in_flight com tela. Nenhuma ação de conta. |
| F0 · Limites em SIM | App · Após a retomada do diário, testar test_simulated_wallet_limit_confirm_reload_and_apply e test_wallet_limit_and_reservation_use_one_revision. Exigir limite conjunto e individual em toda reserva. Falta qualificar risco por Expert e por instrumento. |
| F0/F4 · Saldo em SIM | App · Repetir test_simulated_settlements_explain_two_dates_and_follow_ticket_to_receipt após os limites por carteira. Conferir entrada, parcial, reconciliação tardia, saldo e calendário em UTC. Falta o aceite com lançamentos nativos. |
| F1 · Último recibo | App · Na sequência da conciliação em SIM, repetir os dois casos de test_simulation_socket_recovers_omitted_event_without_skipping_cursor. Exigir a retomada do cancelamento final sem novo comando e o bloqueio durante reconexão. |
| F0 · Perda da resposta | App · Após a retomada do último evento, testar test_simulation_lost_post_response_requires_proof_in_same_tab_after_reload e test_simulated_delayed_and_block_delivery_cannot_both_win. O bloqueio deve competir com a chegada tardia. Sem executor nativo. |
| F3 · Amostras de patrimônio | App · Após a entrega incerta de SIM. Repetir test_equity_sample_chart_keeps_gap_and_never_writes_changed_identity e test_mt5_plus_equity_pg.py. Confirmar conta e servidor na aba Patrimônio. Gravação manual. Ver também a coleta supervisionada. |
| F3 · MP-COL-01/02/07 | App · Após amostras de patrimônio. API e SQLite de ensaio, instância principal. Repetir test_mt5_plus_equity.py, test_mt5_plus_equity_pg.py e test_equity_collector_is_explicit_survives_navigation_and_stops_from_plus. Falta validar fonte nativa, duas instâncias, retomada de pausa persistida, retenção e 8 h. |
| F0 · MP-OCO-02 em SIM | App · Depois de MP-COL-02. Repetir test_simulated_partial_protected_from_first_fill_after_restart e test_stop_competes_with_fill_on_same_partial_revision. Stop e alvo fixos por intenção. Continuam pendentes os métodos do manifesto, Safety e execução nativa. |
| F10 · T8.8 | App · Depois da proteção na primeira execução de SIM. Repetir test_robot_controls.py e test_robot_policy_read_only_missing_invalid_and_insufficient. Travas e política da sessão em Robôs. Sem autorização de lançamento, confirmação do proprietário ou duração DEMO comprovada. |
| F3 · MP-INS-01/02 | App · Após inspeção T8.8. Testar test_mt5_plus_instances.py e test_configure_inactive_instance_in_browser_without_opening_terminal. Próxima prova com dois adaptadores e prefixos distintos. O cadastro não inicia a ponte nem confirma identidade, versão ou corretora. |
| F3 · MP-INS-03/04 | App · Após cadastro. Testar test_mt5_plus_instance_probe.py e test_probe_from_settings_is_scoped_and_loses_old_account_on_error. Somente leitura pontual em processo separado. Confirmar com duas pontes Wine pertencentes ao projeto. Windows nativo e coleta simultânea pendentes. |
| F9 · Catálogo do SDK | App · Sobre ce60a9795297, repetir tests/test_sdk_api.py e a jornada de composição. SDK 1 preserva config e db. Conferir CI Linux e Windows do novo SHA. |
| F3 · Recibos em lote | App · Sobre 7f72e9e91d5d, repetir test_first_load_batches_receipts_without_changing_rows e a jornada das quatro séries com cobertura. Conferir a transação no PostgreSQL em CI. |
| F0 · MP-OCO-01/02 e MP-BOL-07 | App · Sobre 1bb1b7e1cd35. Em SIM, distribuir por percentual, conferir a prévia, confirmar, cruzar um alvo, reiniciar e acionar o stop sobre o saldo. Repetir test_simulated_partial_targets_after_restart e test_individual_stops_survive_restart_without_double_exit para stops único e individuais. Sem qualificação nativa ou planos percentuais na entrada. |
| F0 · MP-PLN-03/05 e MP-POR-03 | App · Sobre 66e5cfc0ce2b. Conferir cinco alvos, direção, comissões, saldo e gráfico original no Dossiê após reiniciar. Repetir test_plan_chart_shows_ordered_levels_risk_and_remaining_on_reload. Pendentes Laboratório e execução nativa. |
| F0 · MP-CAR-04 | App · Sobre 7193ee4f268c, repetir test_wallet_rules_are_confirmed_scoped_and_active_after_restart e test_wallet_stop_cannot_be_changed_with_an_obsolete_dialog. Limite diário, volume e stop somente em SIM. Faltam Safety, executor, Tester e DEMO. |
| F9 · Contexto dos presets | App · Sobre 903b1a5eb5da, repetir test_preset_context_rejects_delayed_open e test_preset_change_during_check_never_saves_previous_values com S09 sintético. Rever também datas e depósito da prova. |
| F7 · MP-PLN-06 | App sobre 5c38be47212e. Em SIM, encerrar só o saldo do alvo escolhido na cotação vigente. Aceite em test_exit_selected_leg_and_recover_remaining_after_restart e test_manual_leg_and_quote_race_close_once. Falta qualificação nativa. |
| F9 · MP-EXT-03/05 | App sobre 27572ed60936. Conferir cada método em test_manifest_renders_each_method_and_preserves_stage e a edição em test_manual_fields_use_manifest_limits_and_preserve_original. Pendentes os grupos condicionais dos demais módulos, comparação de braços e provas nativas. |
| F7 · MP-OCO-03/04 | App sobre e6d7e718db4b. Ajustar a proteção individual no serviço de SIM e preservar preço e saldo após reinício. Testar em test_moving_stop_on_second_leg_after_restart e test_moving_stop_adjustment_and_target_roll_back_together. Falta executor nativo. |
| F0 · MP-CAR-01/02/03 | App sobre c0a50d4ece39. Perfil e capital dos dois espaços de SIM. Conferir em test_named_simulation_wallet_capital_magic_and_archived_receipts. Validar separadamente colisões com Experts e persistência nativa. |
| F0 · MP-POR-01/03 | App sobre b76666683fad. Revisões de planos de saídas em SIM. Conferir test_saved_plan_revision_reopens_in_simulation_and_reconciles_after_restart e o dossiê. Métodos nativos pendentes. |
| F4 · MP-TAG-01/02 | App sobre 9ac810f18168. Verificar a busca pelo segundo magic da posição mista em test_second_magic_in_mixed_position_is_searchable_without_double_counting. A operação permanece incompleta. Falta conferência por instância nativa. |
| F0 · MP-CAR-03 | App sobre 36cd579cb650. Reabrir a carteira arquivada e conferir a ausência de nova entrada, o retorno e os recibos em test_named_simulation_wallet_capital_magic_and_archived_receipts. |

## Dependências operacionais do Plus

As pontas de revisão dos seis P0 estão na linhagem do Extração.
A base de leitura do Plus ainda precisa incorporar os contratos
pertinentes. A ancestralidade, por si só, não qualifica um
modo de conta. Os PRs do App e seus próximos aceites são:

| Prioridade | Revisão no App | Próximo aceite no Plus |
|---|---|---|
| E14-CALC-01 | #313 | Reconciliar a projeção F4 com custos e fills da DEMO. |
| IND-CCI-01 | #314 | Cálculo 2.0 em Operar e Analisar. Falta conferir referência iCCI e ambiente Windows físico. |
| IND-AGGR-01 | #315 | Confrontar o pin de indicadores e conferir revisão intrabar e mudança de barra. |
| E14-METRIC-01 | #316 | Qualificar frescor, cobertura e falha de histórico em F4. |
| E14-SCOPE-01 | #317 | Confirmar escopo de conta, Magic e ativo antes de habilitar o modo de conta. |
| E14-EXEC-01 | #318 | Provar resultado incerto, reinício e reversão com o executor qualificado. |

Atividade informa lacunas e retoma o trecho disponível na F1. A leitura
conflável do terminal recebe snapshot e sequência por assinatura.
Posições abertas e ordens pendentes incluem o escopo confirmado da
conta. Visão geral e Operar retiram os dados anteriores quando
a conta muda ou o socket cai. A prova sintética troca login, servidor
e moeda durante a leitura e só publica os novos dados no escopo certo.
O tópico `jobs` envia o estado atual da fila de trabalhos em Atividade.
Ao reconectar, a tela recebe um snapshot novo da mesma fonte da rota de
consulta e de cancelamento. Durante a desconexão, a tela conserva o
último estado e suspende os comandos de cancelamento.
Os próximos aceites são prova de reconexão com terminal real, identidade
multi-instância até a base e medição de terminal a pixel.
O teste de campo do Super ATR retoma com EURUSD M15/M5 quando o feed
voltar a avançar. Compare nas duas interfaces o sinal de compra, o de
venda e a saída correspondente, com relógio e origem do terminal.

[spec-plus]: docs/propostas/MT5_PLUS_ESPECIFICACAO.md#182-registro-de-implementação

## MT5 Plus · Ordens históricas, 14/12/2026

A aba **Performance → Ordens históricas** consulta as ordens finalizadas
por conta e servidor. O histórico retém o ticket, horário, volume inicial,
estado e proveniência. A leitura de negócios tem recibo próprio. Em
consulta parcial, divergente ou indisponível, a aba mostra a última
tentativa e conserva a cobertura anterior. Divergências preservam o
histórico do ticket. O botão de página usa o recibo da primeira página
como limite, inclusive quando chega uma ordem com horário antigo.

O incremento recupera `7189187ccd5d` sobre a correção de conciliação do
#499. Os testes inserem 260 ordens, com horários coincidentes e volumes
restantes zero. Durante a paginação chegam duas outras ordens, uma
mais recente e uma retroativa. As páginas do recorte aberto retornam
250 e 10. A nova abertura exibe as 262. O cenário com `None` retém o
último recibo válido de ordens e permite confirmar a leitura de negócios.
QA nativo e qualificação do relatório do terminal continuam na fila de F3/F4.

## MT5 Plus · Correções de deals já gravados, 14/12/2026

A sincronização compara cada ticket já gravado com o valor vigente, em
vez de ignorá-lo. Retransmissão idêntica não muda nada. Diferença só em
comentário, identificador externo, motivo ou campo nativo sem coluna fica
registrada como metadado. Diferença em lucro, custos, volume, preço,
sentido, entrada, posição, magic, símbolo, ordem ou horário vira correção
financeira pendente: a operação sai dos totais, do ranking, das curvas e
do Calendário com o motivo `fato_em_revisao`, e Performance mostra o total
como não conciliado. A decisão em Performance › Correções de deals já
gravados exige motivo: aplicar (o valor observado passa a valer em todas
as projeções), rejeitar (mantém o vigente) ou reabrir. O fato original
continua em `_mt5p_account_deals`; observações e decisões ficam em
`_mt5p_account_deal_revisions` e `_mt5p_account_deal_resolutions`.
API: `GET /api/facts/revisions` lista as propostas.
`GET /api/facts/revisions/{id}` recebe login, servidor e decisão e
retorna o impacto estimado contra o vigente e a versão da confirmação.
`POST /api/facts/revisions/{id}/resolve` exige essa versão, além do motivo
e da conta. Em conflito, a tela atualiza a proposta para uma nova decisão.

- Caso da avaliação: líquido 8, repetição sem duplicar, comissão de saída
  −3 pendente e líquido 6 só após aplicar. Testes de metadado, isolamento
  por conta e servidor, reordenação, duas observações divergentes no mesmo
  lote, retificação tardia com reinício, rollback do recibo e decisões
  concorrentes em `tests/test_mt5_plus_account_facts.py`; o fluxo também
  roda em `tests/test_postgresql.py` (CI).
- A base vigente e o impacto são conferidos na transação que registra a
  decisão. O ensaio A/B/C conserva o líquido suspenso quando B foi exibida
  antes de C. Reabrir B depois de C exibe lucro 16 → 10 e líquido estimado
  12 → 6. Quando um conteúdo substituído reaparece e o terminal não
  comprova sua precedência, abre-se outro ciclo de decisão para o ticket.
  A projeção suspende a origem e o destino quando muda a posição.
  A trilha conserva os ciclos e o contexto de cada decisão.
- Retomada do #499, responsável App F3/F4. Repita os testes de fatos,
  API e PostgreSQL para a revisão publicada. Depois confirme o diálogo em
  duas sessões sobre um SQLite de QA e observe Performance e Calendário
  após recarga. Ordens históricas depende desta revisão e parte de
  `7189187ccd5d`, com prova de paginação e indisponibilidade do terminal.
- Medição com 100 mil deals (SQLite em disco): lotes incrementais de 10 e
  510 deals passaram de cerca de 0,10 s para 0,007 s e 0,016 s, porque só
  os tickets do lote são lidos. Reler a janela inteira passou de 0,12 s
  para 1,8 s, porque agora o conteúdo é comparado; 100 mil divergências
  numa leitura levam 12,6 s. Pico de 687 MiB.
- **Sincronizar histórico da conta** usa uma janela de sete dias quando
  a fonte tem um recibo recente do intervalo integral. A primeira
  sincronização, a primeira após sete dias e **Reconciliação integral**
  consultam todo o intervalo. As janelas de negócios e ordens têm
  recibos próprios. A API conserva a leitura integral para chamadas
  sem `mode` e informa as janelas efetivamente usadas.
- Próximo aceite: conferir uma correção real de comissão ou swap com o
  relatório da DEMO e a virada de dia do servidor (E14-CALC-01).

## Robôs · Sinais Super ATR ao vivo

O acompanhamento do cruzamento lê barras M1 da sessão conectada do MT5.
O MT5 Plus mostra a tabela no detalhe do robô. O MT5 Extração usa a aba
Tempo real. Os dois usam o mesmo monitor e as regras causais do backtest.
O índice 0 é a barra em formação e só serve para confirmar a passagem
para uma nova barra. As saídas exibidas são da posição sinalizada. O
terminal fornece cotações e histórico para o acompanhamento.

## Robôs · Cruzamento Super ATR

O robô Python `super_atr_cross` foi incluído nos catálogos de Robôs e
Backtests. Usa OHLC M1 e os pares H1/M20, M30/M10, M15/M5, M10/M3, M5/M2
e M3/M1. A decisão usa dois níveis Super ATR (2, SMA, 1×) fechados, a
execução ocorre na abertura M1 seguinte e o cruzamento oposto inverte a
posição. Lote fixo, spread histórico da barra e avaliação residual rotulada.
O simulador não se conecta ao executor de ordens. A especificação do ativo
pode ser carregada com `mt5x specs --symbols EURUSD`.

A recorrência produziu os mesmos níveis em 19.867 barras nos nove tempos
do par quando comparada ao header HADOUKEN de revisão `d4d389e` pelo
adaptador de pesquisa C++. No recorte EURUSD de 12/10 a 27/11/2026, 50.300
barras M1 do MetaQuotes-Demo e lote 0,01, M15/M5 teve 481 operações,
35,6% de acerto, PF 1,025 e resultado de +4,18 USD. H1/M20 teve 115
operações, PF 1,522 e +38,75 USD. M30/M10 e M5/M2 fecharam negativos.
A especificação do contrato foi observada no terminal demo e a amostra
usou spread da barra, com comissão e slippage zerados. A simulação é
exploratória e o desempenho deve ser verificado em amostra inédita com
custos calibrados antes de qualquer qualificação de uso operacional.

## MT5 Plus · Aclive e declive na angulação

Operar e Analisar usam setas verde-água para aclive e rosa para declive.
O evento continua definido pela entrada em P05 ou P95. O filtro dos
vínculos permite isolar aclives, declives e direções diferentes. A
compatibilidade com a correlação defasada usa o sinal do ângulo medido.
Em Analisar, a resposta histórica do preço por direção é uma leitura
descritiva do relatório congelado em 15, 60 e 120 minutos. A comparação
com barras sem evento e a frequência de viradas ajudam a formular
hipóteses para um protocolo registrado, com reserva inédita.

Na cópia da janela de EURUSD M15, o navegador confirmou 40 coincidências
só em aclive, 24 só em declive e 18 com direções diferentes. O recorte de
60 minutos reteve 39, 24 e 18 barras, respectivamente. As frequências de
viradas foram 64,1%, 45,8% e 44,4%, ante 49,8% nas 2.980 barras elegíveis
da referência. O painel descreve a janela examinada, ainda sem reserva
nova para esta hipótese. O gráfico de Operar também carregou os controles.
O relatório gravado conferiu byte a byte. Onze testes focados passaram.
Doctor offline com 15 OK e três avisos.

## MT5 Plus · Vínculos entre painéis de angulação

Operar e Analisar exibem marcas circulares e linhas pontilhadas opcionais
com os indicadores em painéis separados. Coincidências entre dois ou três
indicadores compartilham a cor da combinação. O Laboratório também usa as
defasagens de direção angular consistentes que constam do relatório salvo,
com conferência da grade de 15 minutos. O gráfico reaproveita os eventos
existentes e conserva os relatórios e a origem das séries.

Validado em Operar e Analisar no navegador integrado em Linux. Na cópia do
estudo salvo de EURUSD M15 com 6.712 barras, 82 barras tiveram eventos em
comum e 12 reuniram os três indicadores. A vista de defasagens desenhou 16
vínculos de RSI para histograma MACD, separados por seis barras, com
correlação de −0,122 em 1.548 pares fora da amostra. O relatório salvo
conferiu byte a byte com o original. Passaram dez testes focados.

## MT5 Plus · Inspeção visual da angulação

Operar e Analisar compartilham a marcação opcional no preço, o foco da
angulação e a vista de investigação. No estudo salvo, localizar um evento
marca a mesma barra no gráfico e na tabela. A inspeção mostra uma ficha por
indicador, com o OHLC na precisão usada no gráfico. A vista de investigação
reaproveita a evidência de origem registrada no relatório congelado.

Validado no navegador integrado em Linux, na cópia do estudo de EURUSD M15
com 6.712 barras. O clique na marca e a navegação por teclado sincronizaram
preço e tabela. Foram exercitados troca de foco, tela cheia, a vista nas duas
telas, troca de tipo de preço e a saída do piloto em M5. A inspeção exibiu
três indicadores e OHLC com cinco casas. O relatório gravado da cópia
conferiu byte a byte com o anterior. Passaram nove testes focados. Doctor
offline com 15 OK, três avisos e zero falhas.

## MT5 Plus · Piloto de angulação em EURUSD M15

A partir de RSI (14), histograma MACD (12, 26, 9) e ATR / close (14), a
prévia calcula ângulo normalizado e desvio angular. A inclinação usa três
barras e a escala, a média e as caudas são estimadas com referências
anteriores de 100 barras. O Laboratório congela ângulos, faixas e eventos
no relatório e permite inspecionar cada entrada nas caudas pelo candle.

No Brave visível em Linux, a cópia SQLite da base habitual tinha 962 barras
de EURUSD M15 com o mesmo hash do original. Operar desenhou os seis canais
com marcadores. Em Analisar, o estudo foi salvo, reaberto após recarga e
conferido com o serviço canônico. Valores e metadados dos eventos coincidiram
com Operar em cada barra. Foram 47 eventos de RSI (25 superiores e 22
inferiores), 27 de histograma MACD (11 e 16) e 19 de ATR / close (10 e 9).

O piloto tem digest próprio para preservar a identidade dos estudos
anteriores. A qualificação preditiva e as relações temporais entre
indicadores ficam para um protocolo próprio. Passaram oito testes focados.
Doctor offline com 15 OK, três avisos e zero falhas. CI da branch e o Windows físico têm validação própria.

## MT5 Plus · Carga automática e painel principal

Operar, Analisar e Preset × ativos começam com carga automática. O estado
manual escolhido pelo usuário é lembrado. A abertura de uma prévia ou curva
gravada continua separada do cálculo explícito do estudo ou do backtest.

Operar e Analisar começam com o painel de preço ampliado. O seletor à esquerda
promove outro painel e move o anterior para baixo, na instância já desenhada.
A régua e as anotações continuam no preço mesmo quando ele fica abaixo.
Em Preset × ativos e Performance por robô, a escolha aparece com curvas em
painéis separados. Performance alterna também acumulado e diário no topo.
O Dossiê aplica a seleção à visualização aberta pelo Plus. O HTML portátil
para download conserva o conteúdo e a identidade da fotografia original.

No Brave visível sobre SQLite isolado, sete rotas abriram com seus gráficos.
O painel de preço voltou ao topo em Operar e Analisar. Foram confirmadas a
troca e a altura do painel em Preset × ativos, o acumulado e o diário em
Performance, a anotação no painel de preço deslocado, a captura PNG e a tela
cheia. Para o Dossiê, os testes locais cobriram a promoção, a integridade da
fotografia e a igualdade do download. Passaram 10 testes focados. Doctor
offline: 15 OK, três avisos e zero falhas.

## MT5 Plus · Visualização dos gráficos em todas as áreas, 12/12/2026

O [PR #483](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/483)
compartilha seleção por escala, renderização e tela cheia entre Operar e
Laboratório → Analisar. A prévia pode carregar indicadores automaticamente
ou sob demanda, na abertura do relógio da base. O resultado canônico usa
fechamento UTC e seus canais congelados. O agrupamento conserva os eixos
independentes e a visibilidade das anotações por revisão. Fatos armazenados,
pulsos vinculados e estratégias continuam com as próprias unidades e semântica.

Preset × ativos oferece auto-carregamento da comparação gravada e seleção local
de curvas, em um eixo percentual ou em painéis. Performance por robô reusa o
mesmo controle de comparação. Performance diária e acumulada, Calendário,
Backtests e Robôs compartilham o visual, o tema e a tela cheia. O eixo de
patrimônio de Backtests e Robôs acompanha a ordem dos pontos gravados.

Validação em Brave visível sobre SQLite isolado no Linux. Foram exercitados
Operar com 41 séries e volume real zerado, Analisar com carga manual e
automática, resposta antiga descartada, mudança de eixos, estudo salvo
e reproduzido pelo serviço canônico e ocultação preservada. Também abriram em
tela cheia as curvas de EURUSD/GBPUSD da mesma revisão, os recortes de
Performance e Calendário e o patrimônio de Backtests e Robôs. Doctor offline:
15 OK, três avisos e zero falhas. Passaram 46 testes focados. CI e Windows
físico têm validação própria.

## MT5 Plus · Indicadores e tela cheia em Operar, 12/12/2026

**Operar → Indicadores** reúne Carregar, Carregar automaticamente, Carregar todos
e Plotar agrupado. A carga usa o catálogo plotável e os valores do registro
canônico. O gráfico preserva as sobreposições no preço, divide eixos entre
unidades compatíveis e usa eixos independentes para RSI e MACD no mesmo painel.
As legendas mostram o último valor disponível. O botão Tela cheia preserva a
instância do gráfico e permite rolar os painéis.

A revisão visual mantém os seis agrupamentos de preço, momentum, inclinação,
amplitude, volatilidade relativa e posição no canal. O desenho acrescenta
degraus e faixas, histograma do MACD por polaridade e aceleração, guias de
RSI, compressão Bollinger × Keltner, marcadores fora dos limites e foco da
legenda. O efeito de inclinação usa a série RSI slope (3) do catálogo e conserva
seus pontos. A mudança visual no ATR usa as 20 observações anteriores, sem
modificar os valores calculados pelo registro.

O agrupamento padrão combina as famílias do catálogo por unidade e concentra o
conjunto em dez painéis com indicadores. O desenho reforça linhas de zero,
separadores e zonas extremas. Os distintivos do eixo mostram uma série por
escala e acompanham o foco. Volume real com zeros em todo o recorte é explicado
no cartão de Indicadores e não abre painel.
O Brave visível confirmou 41 séries e dez painéis em EURUSD M15 com volume
real zerado, além de 42 séries em GBPUSD M15 com volume real informado e zeros
intercalados. Os dois volumes dividiram o painel por eixos. A QA usou SQLite
isolado, 1.000 barras por série, captura PNG, foco, tela cheia e largura de
1.100 px. Passaram 43 testes focados. Doctor offline teve zero falhas.

Na visão sem agrupamento, os painéis individuais apresentam faixa de cabeçalho
com nome, unidade e janela do Donchian. A referência anterior isolada tem
traço mais grosso, cor própria e opacidade plena. **Ir para painel** leva
direto à série em Operar, inclusive em tela cheia.
O Brave visível conferiu 32 painéis individuais e o painel de preço com
EURUSD M15 na base de teste. O salto até largura e distância do Donchian
funcionou na janela normal e em tela cheia. O fluxo agrupado voltou aos
dez painéis, e 43 testes focados passaram.

O cartão Indicadores reúne as séries somente quando compartilham o eixo do
gráfico agrupado. RSI e MACD permanecem seleções distintas, assim como volumes
real e de ticks. Cada grupo mostra a seleção parcial e pode ser selecionado
de uma vez. Os indisponíveis ficam em uma seção própria do cartão.
No Brave visível, o MACD abriu por teclado e mostrou os três canais da mesma
escala. Marcar dois canais exibiu 2/3 e o estado parcial. Em modo manual a
seleção aguardou Carregar. Em modo automático, selecionar o grupo chamou
a API uma vez. A QA usou SQLite isolado. Passaram 43 testes focados.

A revisão por indicador de Operar está na especificação. O volume de ticks usa
a direção do candle de mesmo horário e a contagem continua em ticks. RSI e
posição no canal marcam a entrada nos extremos. As distâncias do Donchian
anterior marcam a primeira passagem pelo limite, e a segunda diferença do
AO tem barras estreitas ao lado do histograma agrupado.
O Brave visível exibiu os 42 indicadores com GBPUSD M15 em uma base SQLite
isolada. Em EURUSD M15, a inspeção do canvas confirmou as três cores do
volume de ticks nos temas escuro e claro. Passaram 43 testes focados.

Na revisão visual passaram 43 testes focados, incluindo os quatro estados
do histograma, os limites de escala e a interpolação de cruzamentos.
O navegador usou EURUSD M15 sintético com 1.000 barras para conferir os
seis painéis, o foco da legenda, a captura PNG e o conjunto completo.

A base SQLite isolada de QA foi aberta pelo launcher do Plus no Brave visível
em Linux. Na série de 1.000 barras, os 42 indicadores plotáveis tiveram valores.
O modo agrupado distribuiu as séries em 16 painéis com indicadores. A QA conferiu
carga manual, automática e completa, seleção removida, resposta atrasada,
eixos independentes, captura PNG, tela cheia, recarga e viewport de 1.100 px.
Passaram 42 testes focados da API, capacidades e launcher. Doctor offline
teve 15 OK, três avisos e zero falhas. A base habitual fica fora desse ensaio.

O [PR #483](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/483) fica
sobre a qualidade por bloco do [PR #482](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/482).
Para retomar MP-DAT-02, o próximo recorte continua sendo avaliar o fallback M1
com proveniência explícita e evidência de calendário e cobertura.

## MT5 Plus · Qualidade da extração por bloco, 12/12/2026

MP-DAT-02 expõe os horários duplicados recebidos da origem em **Dados → Qualidade** e
`mt5x quality --details`, com o mesmo resumo e exemplos. A deduplicação e os relatórios
antigos permanecem compatíveis. Os testes de integração exercitam o extrator canônico
com uma fonte de teste e SQLite isolado, com e sem lacuna intradiária.

O cancelamento e a retomada por bloco já foram exercitados em navegador visível e pelas
rotas canônicas em replay controlado. A prova ao vivo aguarda terminal conectado.
Lacunas entre blocos e completude exigem evidência de calendário e cobertura. O próximo
recorte de MP-DAT-02 é avaliar o fallback M1 com proveniência explícita. Ticks, book,
fontes externas e especificações permanecem no mesmo item do roadmap.

## MT5 Plus · Compatibilidade do #480 e relógio H4/D1, 11/12/2026

O [PR #480](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/480) recebeu
correções de compatibilidade no SHA `789ce802f13db4ade973b756751dde94b17fcba4`. A validação dos datasets v1–v3
aceita a ausência histórica de `offset_state`, obrigatório desde v4, conserva bytes e fatos v2 e impede herança
de evidência de ticks da base atual. A função pública `sdk.super_atr_capabilities` voltou a
dois parâmetros. A CLI com `--pinned-revision` e o Plus continuam usando os objetos Git do
pin HADOUKEN. As regressões começaram em `8651d3b` e `3a8f163`, respectivamente.
Confira os checks da ponta na [aba Checks do #480](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/480/checks).

A prévia de compatibilidade `61def59` foi exercitada em Brave aberto no host com cópia consistente
da base. GBPUSD M2 carregou 7.198 barras e dois incrementais devolveram zero. GBPUSD M5 recebeu
quatro barras. Limites e OHLCV final coincidiram com o terminal, os horários ficaram únicos e
a posição corrente do MT5 ficou fora da extração. O estudo novo conferiu após recarga.
Três revisões históricas conservaram relatório e valores. Na conferência, diferiram somente
`analysis_id` e `formula_source_sha256`, pois o hash inclui `datasets.py`. EURUSD M1 conservou
100.000 barras e a impressão digital medida antes da QA. O atalho precisa da validação do
SHA de entrega e dos gates de CI correspondentes.

O recorte H4/D1 do [PR #481](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/481) registrou aberturas de EURUSD e GBPUSD nos fins de semana
das duas mudanças de horário. [BD05](docs/dados/BD05_TEMPO.md) descreve os limites da leitura
e o próximo aceite. A recusa do Laboratório mantém a seleção e explica os três dados que
faltam. Revisões salvas continuam disponíveis. Para retomar o recorte, obter o calendário
por símbolo e a observação UTC da finalização e do recebimento nas bordas da sessão.
Qualificar e os pendentes de Validar seguem condicionados a #429–#435 em master.

## MT5 Plus · Histórico por ativo e timeframe, 11/12/2026

O modo **Período definido** aceita duas datas no relógio do servidor.
Usa a mesma fila, mantém as barras fora do intervalo e corta o fim
na última barra fechada. O ensaio de uma série EURUSD M1 preservou
15 barras de outro dia e acrescentou 540. Dados extrai vários ativos
do mesmo timeframe em um trabalho, com resultado por ativo e
cancelamento pelo painel ou pela Atividade. A detecção da primeira
data disponível e as demais opções do diálogo Tk seguem na matriz.

Branch `tarefa/mt5-plus-historico-multisserie` sobre o [PR #479](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/479).
**Dados → Histórico de barras do MT5** seleciona o símbolo nativo e o timeframe, carrega uma série nova
ou atualiza a existente pelo extrator canônico e abre o gráfico ou Analisar no mesmo contexto.

Na cópia da base real e no Brave, a MetaQuotes-Demo acrescentou 12 barras a GBPUSD M5 e 11 a EURUSD M15.
GBPUSD H1 gravou 241 barras na primeira carga. Os três candles finais coincidiram com o MT5. No Laboratório,
os estudos `3a22e830aecc`, `6d14ffdc387c` e `acdd8fd7e514` reabriram e conferiram pelo serviço canônico.
Os recortes históricos de GBPUSD M5 (217 barras) e EURUSD M15 (73) verificaram UTC+3 e UTC+2 na mesma janela.

O perfil sazonal automático usa apenas a origem MetaQuotes-Demo no relógio da corretora, de M1 a H1. A
extração também oferece os demais timeframes nativos. O tratamento do relógio sazonal em períodos
maiores depende da semântica de fechamento da corretora. Windows físico e PostgreSQL local permanecem pendentes.
[Especificação §18.2.1ap](docs/propostas/MT5_PLUS_ESPECIFICACAO.md#1821ap-dados-e-laboratório--extração-e-estudo-por-ativo-e-timeframe-11122026).

## MT5 Plus · Relógio sazonal de EURUSD M1, 11/12/2026

Branch `tarefa/mt5-plus-fuso-eurusd` sobre o [PR #478](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/478).
No Laboratório → Analisar, o EURUSD M1 da MetaQuotes-Demo com armazenamento legado e sem offset declarado
usa o perfil `Europe/Athens`. A versão 6 do snapshot conserva os horários do servidor e fixa o equivalente UTC
de cada abertura. Consultas que exigem outro contrato de relógio seguem seus gates.

No Brave visível, cópia da base habitual com as mesmas opções de relógio: 500 barras recentes, estudo
`86213c46b9e9`, e 241 barras reais atravessando a troca de 25/10/2026, estudo `1fab1fcf0029`.
Ambos reabriram e conferiram com o cálculo canônico. A abertura de sexta às 23:59 do servidor correspondeu
a 20:59 UTC, e a de segunda às 00:00 correspondeu a domingo às 22:00 UTC. A entrada de março, a hora
inexistente e a hora repetida têm cobertura em testes. A base habitual segue com 100.000 barras.

Pendência de Dados: recuperar os minutos ambíguos em relógio UTC caso haja negociação na hora repetida.
O teste real de outubro atravessou a mudança durante a pausa semanal, com ambas as regras de horário.
A [especificação §18.2.1ao](docs/propostas/MT5_PLUS_ESPECIFICACAO.md#1821ao-laboratório--relógio-sazonal-no-eurusd-m1-da-metaquotes-demo-11122026)
registra a evidência do perfil. Windows físico e PostgreSQL local pendentes.

## MT5 Plus · Atualização real de EURUSD M1, 11/12/2026

Branch `tarefa/mt5-plus-eurusd-incremental` sobre `tarefa/mt5-plus-super-atr-capacidades`. Ver
[especificação §18.2.1an](docs/propostas/MT5_PLUS_ESPECIFICACAO.md#1821an-dados--atualização-incremental-e-estudo-de-eurusd-m1-11122026)
e [roadmap](docs/ROADMAP.md).

**Dados → Atualizar EURUSD M1 → Abrir gráfico EURUSD M1 → Estudar EURUSD M1**. Em Configurações, conecte antes
ao mesmo servidor declarado no banco. A origem Terminal exige leitura nativa, a Base lê somente o banco e
a Automática tenta as duas. Uma atualização truncada ou com presença de outro servidor é sinalizada, e o
extrator canônico conserva o journal de blocos.

O navegador visível confirmou o percurso com terminal MetaQuotes-Demo e uma cópia privada da base real.
Foram de 100.000 a 114.283 barras únicas, com último candle às 22:10 (relógio do servidor), igual em SQLite
e no gráfico. O estudo de 500 barras de 11/12/2026 usou RSI(14) e ATR/close(14), revisão 1, identificador
`19c78e80f654`. A reabertura após recarga e a conferência canônica foram aprovadas na interface.

A base e a configuração habituais foram preservadas. O perfil de QA declarou UTC+2 com base nos ticks
observados e vale para a janela verificada. A configuração habitual ainda sem offset recusa o congelamento
com diagnóstico explícito. O próximo passo é validar as regras do relógio do broker nas janelas pretendidas
e estender o suporte canônico de snapshots às transições de horário. Matriz 195/548. Windows físico pendente.

## MT5 Plus — Laboratório › Capacidades do Super ATR, 11/12/2026

[PR #477](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/477), em rascunho sobre #476 (`30719f5`). Runtime `3a8f163`, branch `tarefa/mt5-plus-super-atr-capacidades`. Paridade 195/548 (+1).

Em **Laboratório → Características → Capacidades do Super ATR**, **Inspecionar Super ATR** usa os objetos Git locais da biblioteca HADOUKEN configurada em `[ROBOTS] library_dirs`. O manifesto da composição faz parte do artefato da prévia. A API e `analytics features super-atr-capabilities --pinned-revision` devolvem o mesmo contrato: revisão, hashes, quatro saídas, estado do compilador existente e qualificação nativa pendente.

No Brave visível pelo launcher com SQLite separado, foram conferidos o pin `d4d389ee`, hashes do header e do adaptador, quatro saídas e GCC 16.2.1. O checkout em uso no HADOUKEN permaneceu em `1146fdc6`, com o mesmo status. O produtor de materialização permaneceu byte a byte igual. Passaram 15 testes focados, incluindo paridade com a CLI, revisão ausente, compilador ausente, materialização existente e guarda de ordens.

O atalho principal usa `plus-3a8f163f955e` após a validação, com retorno `plus-89db821d2bb5`. O atalho separado de Preset × ativos usa a base sintética própria.

CI do #476 no SHA `30719f5`: lint, PostgreSQL e instaladores passaram. O teste Windows deu timeout de 60 s em `test_ui_robot_context.py::test_backtest_context_wraps_inside_actual_viewport_and_remains_scrollable[1.3333333333333333]`, no percurso Tk. Ubuntu ainda estava em execução na consulta que encontrou a falha. [Job do Windows](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48846585031/job/150200542015)

## MT5 Plus — Laboratório › Séries congeladas no corte, 11/12/2026

[PR #476](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/476), em rascunho sobre `tarefa/mt5-plus-relacoes-salvas` (#475, `0231ef3`). Runtime `89db821` na branch `tarefa/mt5-plus-observacoes-congeladas`. Em **Laboratório → Características → Séries congeladas no corte**, consulte o identificador de um snapshot gravado com o corte e o período da SMA. O serviço fornece as observações e a SMA. A tela exibe um canal e até 100 janelas por página. Paridade 194/548 (+1).

QA pelo launcher no Brave visível, com SQLite sintético privado. O recorte de 205 janelas teve páginas de 100, 100 e 5. Conferidos valor categórico, zero observado, ausência, indisponibilidade, reinício de página ao trocar de série, snapshot ausente, fuso inválido e reabertura do recorte. A lacuna interrompeu a SMA após `1,3333`. Invalidação coberta pelo teste da API. Em **Relações salvas**, a lista nova prevaleceu durante consultas de detalhe atrasadas, com lista vazia e com falha HTTP controlada. A paginação foi exercitada no navegador com limite de dois itens no servidor de QA. **Preset × ativos** mostrou EURUSD e GBPUSD M5, revisão `a075b97d47f1`, com curvas distintas. Passaram 26 testes focados.

O incremento foi recuperado do patch local da sessão interrompida. A prévia de desenvolvimento do atalho principal usa `plus-89db821d2bb5` após a validação, com retorno `plus-0bb2d73e61c5`. O atalho separado de Preset × ativos usa seu próprio SQLite sintético. Terminal real e Windows físico continuam fora desta verificação.

Próximo leitor: `super-atr-capabilities` depende da composição HADOUKEN fixada no manifesto. O checkout existente estava em `1146fdc6`, enquanto o pin do App era `d4d389ee`. `recover-jobs` modifica o journal e tem lote de escrita próprio.

## MT5 Plus — Laboratório › Relações salvas, 11/12/2026

[PR #475](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/475), **rascunho** com base em `tarefa/mt5-plus-consultas-laboratorio` (pilha #441 → #475, todos rascunho). Branch `tarefa/mt5-plus-relacoes-salvas`; código em `0bb2d73`, e este commit registra a matriz, §18.2.1ak, roadmap, plano e o handoff. Sem negociação. Exportação, criação e janelas ficam no Tk.

O que funciona em **Laboratório → Relações e aderência → Relações salvas**:
- lista paginada dos recibos já gravados (`analytics features relation-list`);
- filtros de ativo, timeframe e identificador, com a mesma identidade da CLI;
- detalhe do recibo (`relation-result`): proveniência, estado, suporte temporal, cobertura e motivo;
- reabertura da linha selecionada ao voltar à tela.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-0bb2d73e61c5` (retorno `plus-3d20e1a2fe1f`; `plus-a81b0938a91e` permanece). A consulta lê a base configurada no atalho. O QA usou base e configuração privadas.

Evidência:
- `test_mt5_plus_saved_relations.py`, `test_saved_relation_queries.py`, `test_laboratory_preset_assets.py`, `test_no_order_send.py` e `test_mt5_plus_parity.py`: 24 passaram no snapshot.
- Brave headless, sem GPU e sem erros no console. Três relações sintéticas QA/M1. Conferir qa.positive mostrou +1,0000, 160 pares, 20 sessões e o aviso de recibo original. Filtro OTHER explicou a ausência. Identificador `curto` foi recusado. Sair para Dados e voltar reabriu o mesmo recibo. O filtro pelo identificador isolou uma linha. Próxima ficou desabilitada na página de 25; a paginação sem duplicata está no teste, com `page_size` 1.
- Preset × ativos no mesmo navegador, com o serviço conferido antes: revisão `a075b97d47f1` com EURUSD e GBPUSD M5, escala em fração do capital inicial e moedas não convertidas, aviso de que o último run não é a prova, revisão divergente `09c6ed2200a9` só com EURUSD, e Donchian sem composição fora do gráfico.

Matriz de paridade: 193/548 (+2).

CI conferido, sem reexecutar checks verdes:
- #474 em `3d20e1a`, run [48786967231](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48786967231), seis checks verdes.
- Rerun Windows do #473, run [48442877481](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48442877481), SHA `f7543cc`, sucesso.
- #465 no SHA `4218bf7a169950de072acb5c3db8f9bc61659cc3`: Windows falhou no run [48418753028](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48418753028) e passou no run [48418756799](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48418756799).
- #455, run [48361745159](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48361745159), SHA `a29bdaf`, e #457, run [48361772742](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/48361772742), SHA `195bffb`: os dois falharam só em `tests/test_dashboard_sections.py::test_volume_chart_click_uses_timestamp_not_shifted_render_index`, por timeout de 10 s do Node ao carregar `dashboard/static/js/charts/volume.js`. O diff desses PRs não toca esse teste nem o script. O timeout e os gates ficam.

Pendências do Laboratório: exportação e criação de relações, janelas, carteira Ultra, trajetórias, campanhas de presets, estudo multimercado, carteira de campeões, workflow e o restante de `analytics features`. Qualificar continua na linha #429–#435.

Próximo lote: o próximo leitor de Características ou de relações que já tenha serviço canônico, sem abrir backtest e sem depender da linha #429–#435.

## MT5 Plus — Gráfico em Preset × ativos, 11/12/2026

[PR #474](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/474), branch `tarefa/mt5-plus-consultas-laboratorio`. Em **Laboratório → Consultas da base → Preset × ativos**, **Comparar ativos** desenha na mesma aba a última curva utilizável por ativo dentro da revisão selecionada pelo serviço. O eixo mostra patrimônio em percentual da base de cada curva.

Em Brave com SQLite sintético separado, a revisão `a075b97d47f1` mostrou as curvas de EURUSD e GBPUSD em M5. A amostra tinha execuções repetidas suficientes para ocupar as oito primeiras curvas da resposta com EURUSD e uma revisão diferente mais recente. O gráfico ainda mostrou os dois ativos da mesma revisão. A consulta com Donchian gravado em um único ativo explicou a falta de comparação. Seis testes focados de Laboratório, API e guardas de ordens passaram.

Para testar pelo atalho **MT5 Plus (prévia, sem negociação)**, use um robô que tenha curvas gravadas em pelo menos dois ativos com a mesma composição comprovada. O teste de navegador usou uma base isolada e o atalho mantém a configuração habitual.

## MT5 Plus — Laboratório › Consultas da base e matrizes do estudo salvo (PR474), 10/12/2026

PR474, **rascunho** com base em `tarefa/mt5-plus-recursos-automacao` (pilha #441 → #474, todos rascunho). Branch `tarefa/mt5-plus-consultas-laboratorio`; código em `d0d69d7`, e o commit seguinte só registra matriz de paridade, §18.2.1aj, roadmap, plano e este handoff. Sem negociação.

O que funciona no **Laboratório**:
- **Consultas da base**: catálogo, inventário paginado, fontes, derivadas de dia exato (resumo e comparação sincronizada), execuções gravadas com comparação e HTML, preset × ativos;
- no **Analisar**, matriz de relação e matriz-alvo do estudo aberto.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-d0d69d737b52` (retornos `plus-a81b0938a91e` e anteriores).

Evidência:
- Novo `test_lab_queries_and_study_matrices_match_the_cli`; suíte inteira do Plus com guardas e Recursos (144 passaram, cobrindo também o PR473).
- QA pelo launcher com derivadas, backtests e estudo sintéticos e Brave headless; sem erros no console.

Matriz de paridade: 191/548 (+9).

CI no mesmo fechamento: o check Windows do #473 caiu por timeout (60 s por teste) no teardown de `test_ui_scope_comparison::test_legacy_run_without_scope_keeps_history_readable`, teste de tela do Tk sem relação com Recursos, que levou 66 s contra 12 s no #472; localmente o arquivo passa em 33 s. O job foi reexecutado sem mudança de código.

Pendências do Laboratório: carteira Ultra (`ultra-*`), relações e campanhas de presets da UI do Tk, trajetórias (`trajectory-*`), estudo multimercado, carteira de campeões, `workflow`, `analyze` (comando avulso) e o restante de `analytics features`.

## MT5 Plus — Configurações › Recursos: limites, automação, pastas e espaço ordenável (PR473), 09/12/2026

PR473, **rascunho** com base em `tarefa/mt5-plus-robos-seguranca` (pilha #441 → #473, todos rascunho). Branch `tarefa/mt5-plus-recursos-automacao` (a `tarefa/mt5-plus-recursos` é o primeiro lote de Recursos); código em `a81b093`, e o commit seguinte só registra matriz de paridade, §18.2.1ai, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Configurações › Recursos**:
- **Salvar limites** (disco livre, tamanho da base, retenção por ativo) e a **Automação opt-in** (ações, regras, formato, números, Salvar e Rodar um ciclo agora), gravados em `[RESOURCES]` do `config.ini` real, como o Tk;
- pastas do arquivo e das cópias listadas; tabela de espaço ordenável;
- "Apagar arquivos antigos" e "Mostrar protegidas" agora com E2E.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-a81b0938a91e` (retornos `plus-b91c4a4f0888` e anteriores). **Atenção:** pela release, Salvar limites e Salvar automação gravam no `config/config.ini` do projeto (o mesmo do Tk).

Evidência:
- Novo `test_resources_limits_automation_cycle_and_folders_follow_the_tk_and_cli`; API, guardas, matriz e `resources` (87), testes do Plus do lote (7), tela de Recursos do Tk (1); métodos Salvar do Tk exercitados sem janela.
- QA pelo launcher a partir do snapshot (logs/ e exports/ isolados) com Brave headless; sem erros no console.
- A suíte inteira do Plus não foi repetida: memória do host no limite da reserva (apps do usuário). Fica com o CI.

Matriz de paridade: 182/548 (+13).

Pendências de Configurações: sessões, Google Drive, pacotes de migração, conferência de cópia e restauração (ausentes desta composição), arranjo da janela do MT5 e PARAR TUDO (F6/F8), atalhos do sistema.

## MT5 Plus — Robôs: bateria de segurança, contrato, arquivos e Dossiê do robô (PR472), 09/12/2026

PR472, **rascunho** com base em `tarefa/mt5-plus-caracteristicas` (pilha #441 → #472, todos rascunho). Branch `tarefa/mt5-plus-robos-seguranca` (a `tarefa/mt5-plus-robos` é o primeiro lote de Robôs); código em `b91c4a4`, e o commit seguinte só registra matriz de paridade, §18.2.1ah, roadmap, plano e este handoff. Sem negociação e sem controle de robôs.

O que funciona no detalhe do robô:
- **Bateria de segurança** sem `--deep` sobre o backtest escolhido, com preset, relatório e histórico (`_robot_checks`);
- **Contrato do SDK** (`robots validate`) para MQL5;
- **Arquivos do robô** e **Dossiê do robô** já no modo robô;
- "Comparar lote desta revisão" agora comprovado com um plano de TFs.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-b91c4a4f0888` (retornos `plus-e9b22076bd29` e anteriores). A bateria grava o resultado na base configurada, como a CLI.

Evidência:
- Novo `test_robot_battery_contract_and_files_follow_the_cli`; Plus, guardas, contrato e bateria de robôs (136 passaram).
- QA pelo launcher com plano de TFs sintético e a biblioteca MQL5 de teste; bateria e contrato iguais à CLI; sem erros no console.

Matriz de paridade: 169/548 (+4).

Pendências de Robôs: controles de sessão (iniciar, STOP, aplicar preset, relatório da sessão; F8, fora do Plus sem negociação), bateria completa e backtest MQL5 no Tester, criar preset, Super ATR de pesquisa e `cli:robots` como comando inteiro.

## MT5 Plus — Laboratório › Características: o store de `mt5x analytics features` (PR471), 09/12/2026

PR471, **rascunho** com base em `tarefa/mt5-plus-minha-base` (pilha #441 → #471, todos rascunho). Branch `tarefa/mt5-plus-caracteristicas`; código em `e9b2207`, e o commit seguinte só registra matriz de paridade, §18.2.1ag, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Laboratório › Características**:
- catálogo e definições (todas as versões, detalhe em JSON) e dependentes de uma fonte alterada;
- no corte: valores, série paginada, contexto da decisão e exportação CSV;
- séries com fatos gravados e fontes econômicas;
- **materializar** o registry sobre barras derivadas, em segundo plano, cancelável e em Atividade.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-e9b22076bd29` (retornos `plus-b8900e3a5268` e anteriores). Materializar precisa de barras derivadas por sessão (`mt5x resample --session-aware`, com terminal) e grava na base configurada.

Evidência:
- Novo `test_features_catalog_queries_export_and_materialization_match_the_cli`; Plus e guardas (95 passaram).
- QA pelo launcher com M5 derivado sintético e Brave headless; valores, série e contexto iguais à CLI na mesma base; sem erros no console.

Matriz de paridade: 165/548 (+12 de `analytics features`).

Pendências de Características: `compute`, relações, snapshots, menções, compostos, `macro-collect`, `super-atr-*` e `recover-jobs`.

## MT5 Plus — Dados › Minha base: colunas do Tk, favoritos, benchmark e bateria de backtests (PR470), 09/12/2026

PR470, **rascunho** com base em `tarefa/mt5-plus-calendario` (pilha #441 → #470, todos rascunho). Branch `tarefa/mt5-plus-minha-base`; código em `b8900e3`, e o commit seguinte só registra matriz de paridade, §18.2.1af, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Dados**:
- a tabela é a "Minha base" do Tk: volume, robô lucrativo, situação, benchmark, favoritos no topo e ordenação pelo cabeçalho;
- marcar e desmarcar todos, favoritar, editar o benchmark (gravados em `_asset_prefs`, onde o Tk lê);
- **Iniciar backtest** das séries marcadas (robôs Python), com andamento, cancelar e a bateria em Atividade;
- em cada série: gráfico, Laboratório, qualidade, exportar e **Dossiê** já com ativo e TF.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-b8900e3a5268` (retornos `plus-6375c5579f97` e anteriores). Atenção: favoritar e editar benchmark gravam na base configurada (a mesma do Tk), e a bateria grava backtests nela.

Evidência:
- Novo `test_my_base_rows_favorites_benchmark_and_battery_follow_the_tk_inventory`; Plus, guardas, `asset_table`, inventário e executor (145 passaram, 1 pulado).
- QA pelo launcher com base sintética privada e Brave headless; números da bateria iguais a `mt5x robots backtest`; sem erros no console.

Matriz de paridade: 153/548 (+9 da Minha base).

Pendências de Dados: tudo que precisa do terminal (extrair, atualizar, ticks, book, símbolos, especificações, agendamento, coleta em tempo real, controle do MT5, aba Ativos); "Preparar campanha", backtest pela célula e as colunas de Experts.

## MT5 Plus — Calendário: visão anual, agrupamento declarado e o dia por robô e ativo (PR469), 09/12/2026

PR469, **rascunho** com base em `tarefa/mt5-plus-performance` (pilha #441 → #469, todos rascunho). Branch `tarefa/mt5-plus-calendario`; código em `6375c55`, e o commit seguinte só registra §18.2.1ae, roadmap, plano e este handoff. Sem negociação.

O que funciona no **Calendário**:
- grade mensal e **visão anual** dia a dia com escala divergente e o valor escrito; navegação por mês e ano; totais do mês e do ano;
- agrupamento **pela saída ou pela entrada**, declarado no selo; filtros de origem, magics e ativos como em Performance;
- clique no dia: métricas, **por robô** e **por ativo**, curva do dia e operações (MP-CAL-02).

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-6375c5579f97` (retornos `plus-c7fbf16cbc55` e anteriores). Precisa da conta sincronizada em Performance.

Evidência:
- Novo `test_calendar_grouping_filters_year_totals_and_day_detail_follow_the_projection`; Plus, projeção, guardas e dashboard de robô (123 passaram).
- QA pelo launcher com 250 operações sintéticas em dois anos e Brave headless; sem erros no console.

Matriz de paridade: 144/548 (Calendário não tem linhas próprias).

Pendências do Calendário: curva de 1 s do dia e a sessão do instrumento como dia de pregão (coletor, F3; §13.6).

## MT5 Plus — Performance: recortes da conta e o livro de operações dos robôs (PR468), 09/12/2026

PR468, **rascunho** com base em `tarefa/mt5-plus-operar` (pilha #441 → #468, todos rascunho). Branch `tarefa/mt5-plus-performance`; código em `c7fbf16`, e o commit seguinte só registra matriz de paridade, §18.2.1ad, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Performance**:
- aba **Conta**: filtros manual × automático, magics e ativos; curva consolidada ou por magic; resultado diário com distribuição e sequências; cartões de melhor/pior robô, resultado do dia e drawdown atual; lucro × prejuízo por robô; ranking com colunas escolhíveis, tela cheia e CSV; operações com duração e CSV;
- aba **Livro dos robôs**: o de `mt5x trades` (importar, runs, trajetória, relatório, insights, simulação de regras, comparação de modos e calendário econômico status/importação), pelas mesmas funções de dados da CLI.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-c7fbf16cbc55` (retornos `plus-c163c02ab928` e anteriores). A aba Conta precisa da conta sincronizada; o livro usa os backtests já gravados.

Evidência:
- Novos `test_performance_filters_curves_by_magic_daily_and_cards_follow_the_projection` e `test_trades_ledger_import_runs_analysis_compare_and_calendar_match_the_cli`; suítes do Plus, do livro, `test_no_order_send` e `test_audit` (118 passaram) e projeção/livro/trajetória (198 passaram, 11 pulados).
- QA pelo launcher com base, backtests, fatos e eventos sintéticos privados e Brave headless; números do livro iguais à CLI na mesma base; sem erros no console.

Matriz de paridade: 144/548 (+8 linhas de `mt5x trades`).

Correção de CI no mesmo fechamento: o CI Windows do #463 falhou em `test_backtests_strategies_and_strategy_backtest_match_the_cli` porque o teste lia o CSV de `--trades-out` com `read_text()`, que converte o `\r\n` que o pandas grava no Windows (a API devolve os mesmos bytes). O teste passou a comparar os bytes em `30af4da` (#463), propagado por merge até o #468 (`344511d`). A release `plus-c7fbf16cbc55` não muda (só teste).

Pendências da Performance: curva de 1 s e cartões ao vivo com pendentes, MFE/MAE e motivo de saída da conta, conferência com o relatório do MT5 (coletor, F3/F4); `trades calendar install|export` (terminal real); `trades fidelity|opportunities|recovery|router` não existem nesta composição.

## MT5 Plus — Operar em leitura: gráfico e histórico do dia (PR467), 09/12/2026

PR467, **rascunho** com base em `tarefa/mt5-plus-configuracoes` (pilha #441 → #467, todos rascunho). Branch `tarefa/mt5-plus-operar`; código em `c163c02`, e o commit seguinte só registra §18.2.1ac, roadmap, plano e este handoff. Sem negociação: a boleta continua "em breve" (F6).

O que funciona em **Operar**:
- gráfico em **velas, barras ou linha**, **Captura (PNG)**;
- com o gráfico em foco, **dígitos + Enter** trocam o TF e o **botão do meio** mede preço, pontos, % e barras (Esc sai);
- **Histórico do dia**: operações de hoje (dia do servidor por `[APP] broker_utc_offset`) a partir dos fatos gravados da conta, como em Performance.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-c163c02ab928` (retornos `plus-13561027c361` e anteriores). Para ver o histórico, sincronize a conta em Performance.

Evidência:
- Suítes do Plus (130 passaram, 2 pulados), com o novo `test_operate_day_history_uses_the_server_day_and_the_performance_projection`.
- QA da release pelo launcher, base e fatos sintéticos privados e Brave headless: tipos de gráfico, captura, atalho M15, régua e Esc, histórico com as 2 operações de hoje; sem erros no console.

Matriz de paridade: 136/548 (Operar não tem linhas próprias).

Correção de CI no mesmo fechamento: o CI ubuntu do #464 falhou em `test_no_order_send` (e, por consequência, em dois testes de `test_audit`) porque um comentário de `api/cockpit_view.py` citava o nome da chamada de envio de ordem; o comentário foi reescrito em `9a9d544` (#464) e propagado por merge até o #467 (`66f761d`). Guarda e auditoria passam localmente (11 testes). A release de prévia `plus-c163c02ab928` tem só esse comentário diferente.

Pendências do Operar: boleta, intenções e trilha de auditoria (executor MQL5 sobre a Safety, F6), linhas de ordem/SL/alvo interativas, paleta de estudos (desenhos) e painéis salváveis (layouts, F5).

## MT5 Plus — Configurações: aparar, órfãos, voltar a uma cópia e diagnóstico (PR466), 09/12/2026

PR466, **rascunho** com base em `tarefa/mt5-plus-dossie` (pilha #441 → #466, todos rascunho). Branch `tarefa/mt5-plus-configuracoes`; código em `1356102`, e o commit seguinte só registra matriz de paridade, §18.2.1ab, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Configurações**:
- **Recursos**, com confirmação em cada ação:
  - **Aparar séries**: por tabela e dias, ou pela retenção, com o plano na pergunta;
  - **Registros órfãos**: lista e **Limpar**;
  - **Apagar arquivos antigos**;
  - **Voltar a esta cópia**: recusada com trabalho em andamento, e guarda antes o estado atual;
  - **Marcar/Desmarcar todas** e **Mostrar protegidas** na higienização.
- **Diagnóstico**: **Diagnóstico do ambiente** (`mt5x doctor`).

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-13561027c361` (retornos `plus-3b895a3726d6` e anteriores). **Atenção:** estas ações agem na base configurada e em `logs/` e `exports/` do projeto; teste numa base de teste.

Evidência:
- Suítes do Plus, Recursos e doctor (192 passaram, 2 pulados), com o novo `test_resources_orphans_trim_files_restore_backup_and_doctor_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: órfão, aparar, cópia → aparar → voltar à cópia, marcar/desmarcar e diagnóstico, iguais à CLI; sem erros no console.

Matriz de paridade: 136/548 verdes. "Apagar arquivos antigos" e "Mostrar protegidas" seguem pendentes de QA ponta a ponta.

Pendências de Configurações: salvar limites, automação opt-in, sessões, Google Drive, arranjo da janela do MT5 e PARAR TUDO (F6), atalhos e tema do Tk.

## MT5 Plus — Dossiê: fotografia DASH de ativo ou robô (PR465), 09/12/2026

PR465, **rascunho** com base em `tarefa/mt5-plus-visao-geral` (pilha #441 → #465, todos rascunho). Branch `tarefa/mt5-plus-dossie`; código em `3b895a3`, e o commit seguinte só registra matriz de paridade, §18.2.1aa, roadmap, plano e este handoff. Sem negociação.

O que funciona no **Dossiê**:
- **Gerar dossiê** (`mt5x dashboard`): modo ativo (ativo, TF, corte com fuso e janela opcional) ou modo robô (robô, corte e execução opcional);
- resumo com seções (estado e se ficam ocultas), capacidades e erros;
- **Abrir o dossiê** numa aba e **Baixar HTML**: o mesmo documento de `--html`, autossuficiente, com a CSP dele.

Mudança transversal: a proteção da API mantém a CSP de uma rota que já traz a sua (só o documento do Dossiê faz isso); as demais respostas seguem com a da casca.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-3b895a3726d6` (retornos `plus-49f6f645f3b9` e anteriores).

Evidência:
- Suítes do Plus e do Dashboard (250 passaram, 6 pulados), com o novo `test_dossier_matches_the_dashboard_cli_in_asset_and_robot_modes`.
- QA da release pelo launcher, base sintética privada e Brave headless: modos ativo e robô com fotografias iguais à CLI; documentos abertos com a própria CSP e o script conferindo a fotografia; sem erros no console.

Matriz de paridade: 126/548 verdes.

Pendências do Dossiê: produtor de surpresa (DASH), consolidação do Dashboard Flask e do painel vivo como rotas da API (§17.3).

## MT5 Plus — Visão geral: carteira, alertas e trava PARAR TUDO (PR464), 09/12/2026

PR464, **rascunho** com base em `tarefa/mt5-plus-backtests` (pilha #441 → #464, todos rascunho). Branch `tarefa/mt5-plus-visao-geral`; código em `49f6f64`, e o commit seguinte só registra a linha `cli:portfolio` (ainda pendente), §18.2.1z, roadmap, plano e este handoff. Sem negociação.

O que funciona na **Visão geral**, tudo em leitura:
- **Carteira e risco até o stop** (`mt5x portfolio`): pela ponte com o terminal conectado ou, sem ele, pelo retrato do HDK_AccountGuardian; estado, risco das posições e das ordens, flutuante, sem stop e por dono;
- **Alertas e travas**: PARAR TUDO ligado (arquivo de parada), carteira em ALERTA, sem stop, risco incompleto, donos compartilhados, séries desatualizadas e ativos sem especificação;
- **Robôs** por estágio e validações; **Trabalhos** em andamento; conta, posições e ordens ao vivo como antes.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-49f6f645f3b9` (retornos `plus-b77c525fff50` e anteriores).

Evidência:
- Suítes do Plus e da carteira (160 passaram, 2 pulados), com o novo `test_cockpit_portfolio_and_kill_switch_follow_the_cli` (ponte simulada igual a `mt5x portfolio`, guardião igual a `--guardian`, trava).
- QA da release pelo launcher, base sintética privada, prefixo Wine de QA e Brave headless: sem retrato, com retrato sintético (igual à CLI), trava ligada, trabalho em andamento; sem erros no console.

Matriz de paridade: 125/548 verdes. `cli:portfolio` segue pendente até QA com terminal real.

Pendências da Visão geral: patrimônio do dia (F3), perda do dia × limite e stop global (Safety, F3/F6), robôs em operação (F8), Jornada do ativo (linha #429 → #435).

## MT5 Plus — Backtests: estratégia, lote e guia das estratégias (PR463), 09/12/2026

PR463, **rascunho** com base em `tarefa/mt5-plus-atividade` (pilha #441 → #463, todos rascunho). Branch `tarefa/mt5-plus-backtests`; código em `b77c525`, e o commit seguinte só registra matriz de paridade, §18.2.1y, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Backtests**:
- **Backtest de estratégia** (`mt5x backtest`): estratégia, ativo, TF, parâmetros (padrões editáveis) e período; métricas, curva, saídas, notas e operações, com **Baixar operações (CSV)** igual ao `--trades-out`;
- **Lote de backtests** (diálogo "Iniciar backtest" do Tk, ação Backtest do painel, `mt5x robots backtest r1,r2 --symbols --tfs`): robôs Python × ativos × TFs, **Selecionar todos os robôs**, **Limpar seleção**, pular o já testado, **Cancelar lote**; o lote também aparece na fila da Atividade e fica retomável por `--batch-id`;
- **Estratégias** (`mt5x strategies`, "Sobre as estratégias" do Tk).

Robôs MQL5 continuam no Strategy Tester do MT5 Extração.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-b77c525fff50` (retornos `plus-c6be28e90516` e anteriores). Backtests e lotes gravam runs na base configurada; teste numa base de teste.

Evidência:
- Suítes do Plus (126 passaram, 2 pulados), com os novos `test_backtests_strategies_and_strategy_backtest_match_the_cli` e `test_backtest_batch_matches_the_cli_and_cancels_from_the_queue`.
- QA da release pelo launcher, base sintética privada e Brave headless: backtest de estratégia e CSV iguais à CLI; lote de 12 igual à CLI; lote de 33 cancelado entre testes; sem erros no console.

Matriz de paridade: 125/548 verdes.

Pendências de Backtests: `mt5x portfolio` (terminal), Strategy Tester e replay MQL5, controles de janela do Tk, campanhas operacionais e planos JSON (linha #429 → #435).

## MT5 Plus — Atividade: trabalhos, retrato, auditoria e comandos (PR462), 09/12/2026

PR462, **rascunho** com base em `tarefa/mt5-plus-robos` (pilha #441 → #462, todos rascunho). Branch `tarefa/mt5-plus-atividade`; código em `c6be28e`, e o commit seguinte só registra matriz de paridade, §18.2.1x, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Atividade**:
- **Trabalhos:** estudos do Laboratório, validações do Filtro C e execuções de campanha desta sessão, com estado, etapa, progresso, tempo e **Cancelar** (o que já foi gravado fica);
- **Retrato do projeto** (`mt5x status`): base, robôs, validações e próximas ações sugeridas; relido quando um trabalho termina;
- **Auditoria** (`mt5x audit`): gravidade mínima que bloqueia e consulta opcional da conta conectada, somente leitura;
- **Comandos da CLI** (`mt5x commands`), filtráveis; eventos ao vivo e logs como antes.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-c6be28e90516` (retornos `plus-88562fa976b6` e anteriores). Para ver um trabalho na fila, peça uma validação em Laboratório › Validar e comparar e abra a Atividade.

Evidência:
- Suítes do Plus (124 passaram, 2 pulados), com os novos `test_activity_status_audit_and_commands_match_the_cli` e `test_activity_jobs_list_and_cancel_the_session_work`.
- QA da release pelo launcher, base sintética privada e Brave headless: retrato, auditoria e comandos iguais à CLI (objeto `data` inteiro); validação de 33 combinações cancelada pela fila em 3,8 s; sem erros no console.

Matriz de paridade: 117/548 verdes.

Pendências da Atividade: extração (Iniciar, Atualizar até agora, Cancelar) com terminal, atalhos na área de trabalho e no menu, notificações, eventos por instância (F6/F8).

## MT5 Plus — Robôs: detalhe, backtest Python, reler e importar (PR461), 09/12/2026

PR461, **rascunho** com base em `tarefa/mt5-plus-recursos` (pilha #441 → #461, todos rascunho). Branch `tarefa/mt5-plus-robos`; código em `88562fa`, e o commit seguinte só registra matriz de paridade, §18.2.1w, roadmap, plano e este handoff. Sem negociação.

O que funciona em **Robôs**:
- **Reler o catálogo** e **Importar** (caminho de um `.mq5`/`.ex5` ou de uma pasta deste computador);
- clicar num robô abre o detalhe: fatos, avisos, parâmetros com os valores do código ou de um preset e o risco, validações, backtests e baterias gravados;
- **Rodar backtest** das estratégias Python (ativo, TF e período), com métricas, curva e notas; **Comparar lote desta revisão** para runs de um plano;
- ligações para Laboratório › Validar e comparar e para o Dossiê.

Mesmos serviços de `mt5x robots` e do painel do robô do Tk. Robôs MQL5 continuam no Strategy Tester do MT5 Extração; nada aqui opera robôs.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-88562fa976b6` (retornos `plus-d2d0501eca85` e anteriores). Importar grava o caminho no catálogo da base configurada.

Evidência:
- 100 testes focados (Plus, catálogo e backtest de robôs), com o novo `test_robots_detail_backtest_reload_and_import_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: importar arquivo e pasta, detalhe MQL5, backtest Python e Reler; backtest e catálogo iguais à CLI.

Matriz de paridade: 113/548 verdes.

Pendências de Robôs: Robôs em operação (F8), bateria, Strategy Tester (backtest e replay MQL5), presets e PLAY DEMO, abrir a pasta do robô, Super ATR de pesquisa, controles da sessão do robô.

## MT5 Plus — Configurações › Recursos (PR460), 09/12/2026

PR460, **rascunho** com base em `tarefa/mt5-plus-dados` (pilha #441 → #460, todos rascunho). Branch `tarefa/mt5-plus-recursos`; código em `d2d0501`, e o commit seguinte só registra matriz de paridade, §18.2.1v, roadmap, plano e este handoff. Sem negociação.

O que funciona em Configurações › **Recursos**:
- espaço e saúde da base (base, disco, pastas, crescimento, alertas) e as maiores tabelas;
- higienização: candidatas com motivo, protegidas e **Arquivar marcadas**;
- arquivo com **Restaurar**; cópias com **Fazer cópia agora**; **Otimizar**;
- logs e exportações antigos (só a lista) e o histórico de ações (mais novo primeiro).

Cada ação pergunta antes (HTTP 428, como o `--yes` de `mt5x resources`) e fica no histórico com origem `plus`. Voltar a base a uma cópia, aparar, apagar arquivos e órfãos, automação, sessões e Drive seguem no MT5 Extração.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-d2d0501eca85` (retornos `plus-ab6809abb3fd` e anteriores). Atenção: as ações agem na base configurada; teste numa base de teste.

Evidência:
- 105 testes focados (Plus e recursos), com o novo `test_resources_status_scan_backup_vacuum_archive_restore_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: medição, cópia, otimizar, arquivar e restaurar pela tela; leituras iguais à CLI.

Matriz de paridade: 107/548 verdes.

Pendências de Configurações: voltar a uma cópia, aparar séries, apagar arquivos/órfãos, automação opt-in, sessões, Google Drive, arranjo da janela do MT5 e trava do PARAR TUDO (terminal/F6), diagnóstico do ambiente (`mt5x doctor`), atalhos e tema do Tk.

## MT5 Plus — Dados: qualidade, resample e exportação (PR459), 09/12/2026

PR459, **rascunho** com base em `tarefa/mt5-plus-compor-manual` (pilha #441 → #459, todos rascunho). Branch `tarefa/mt5-plus-dados`; código em `ab6809a`, e o commit seguinte só registra matriz de paridade, §18.2.1u, roadmap, plano e este handoff. Sem negociação.

**Qualificar adiado:** o Ultra, a carteira, a campanha operacional e os pares de preset existem só na linha do Pilar Operacional (PRs rascunho #429 → #435, 286 commits fora de `master`). O usuário escolheu seguir pelas telas do Plus que já estão em `master` até essa linha ser integrada.

O que funciona em **Dados**:
- por série: **Qualidade** (blocos, resumo, problemas e exemplos) e **Exportar** (CSV, Excel, Parquet ou DuckDB, com intervalo de datas opcional);
- **Resample offline** (ativos, origem, TFs a montar e janela); o inventário é relido em seguida;
- **Exportar múltiplas tabelas** (.xlsx, CSV em .zip ou .duckdb).

Mesmos serviços de `mt5x tables/quality/resample/export` e das exportações do Tk. O filtro WHERE livre do Tk não existe aqui (risco de SQL pela API local): só intervalo de datas validado e tabela da lista da base. Os downloads saem de uma pasta temporária em `exports/`, apagada depois do envio.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-ab6809abb3fd` (retornos `plus-2984e3829e44` e anteriores).

Evidência:
- 122 testes focados (Plus, exportação colunar, resample, qualidade e CLI), com o novo `test_data_tables_quality_resample_and_export_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: qualidade com lacuna, quatro formatos, janela de um dia, resample e exportação múltipla; tabelas, qualidade, resample, CSV e Parquet iguais à CLI; sem temporários em `exports/`.

Matriz de paridade: 93/548 verdes.

Pendências de Dados: extração, atualização, ticks, book e especificações (terminal); fontes públicas B3/cripto; resample por sessão (terminal); backup cifrado e restauro.

Próximos candidatos sem gate externo: Configurações (72 linhas), Robôs em leitura (catálogo, contrato) e Atividade.

## MT5 Plus — Compor completo (PR458), 09/12/2026

PR458, **rascunho** com base em `tarefa/mt5-plus-padroes` (pilha #441 → #458, todos rascunho). Branch `tarefa/mt5-plus-compor-manual`; código em `2984e38`, e o commit seguinte só registra matriz de paridade, §18.2.1t, roadmap, plano e este handoff. Sem negociação.

O que passa a funcionar em Laboratório › **Compor**:
- **Editar este Manual:** parâmetros da estratégia, lotes e os grupos da composição; **Conferir alterações** (Composition + adaptador nativo, como a prévia do Tk) e **Salvar revisão** (a nova revisão fica selecionada);
- **Salvar como Manual** e **Renomear**, com a prévia do nome de arquivo;
- **Importar Manual…** com o pacote `.zip` baixado do Compor;
- **Consultar resultados salvos** pela execução do contexto de teste (início, fim e depósito).

Default continua imutável; revisão de outra fonte é só consulta. Backtest e Replay nativos seguem no MT5 Extração.

Correções: o detalhe mostra o nome atual do Manual (antes ficava o rótulo da revisão após Renomear); números float voltam ao tipo da revisão de origem, sem revisões espúrias vindas do JSON do navegador.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-2984e3829e44` (retornos `plus-a390842b020a` e anteriores). A biblioteca de uso precisa estar numa revisão HADOUKEN aprovada (achado do PR452).

Evidência:
- 78 testes focados (Plus, presets Manual e percurso Tk), com o novo `test_compose_edit_revision_manual_rename_import_and_evidence_like_the_tk`.
- QA da release pelo launcher, base sintética privada, S09 2.13 aprovado e Brave headless: Manual, edição, revisão v2, conferência sem mudança, renomear e importação numa segunda base igual ao `import_manual` do Tk.

Matriz de paridade: 81/548 verdes.

Pendências do Compor: Backtest e Replay nativos (terminal); exibir uma prova nativa salva (só o caminho sem prova foi exercitado); presets Defensivo, Maximalista e Ultra.

Depois: Qualificar.

## MT5 Plus — Validar e comparar: padrões T13.4 (PR457), 09/12/2026

PR457, **rascunho** com base em `tarefa/mt5-plus-matriz-resultados` (pilha #441 → #457, todos rascunho). Branch `tarefa/mt5-plus-padroes`; código em `a390842`, e o commit seguinte só registra matriz de paridade, §18.2.1s, roadmap, plano e este handoff. Sem negociação.

O que funciona em Laboratório › Validar e comparar › **Padrões T13.4**:
- **1 · Recorte:** escolher série e família, Qualificar (elegibilidade, qualidade e limitações) e Congelar recorte;
- **2 · Nova campanha:** Montar rascunho com os recortes congelados (roster e janelas 60/20/20 em UTC), revisar o JSON e Registrar campanha;
- **3 · Campanhas:** janelas, cobertura, exposição por papel e tentativas; **Nova tentativa** (família, parâmetros, horizonte, versões de relógio/calendário e modelo de custo); **Avaliar** contra um snapshot do roster; **Recibo** com fatos e HTML.

Mesmos serviços de `mt5x laboratory pattern-*` e `mt5x experiments pattern-*`; recibos são exploratórios. Os pares de preset (`paired-*`) vivem só na linha #435.

**Achado:** `experiments.store.overlapping` compara janelas com `<=`, mas as janelas da campanha são semiabertas; com fim do treino = início da validação, avaliar no treino marca também a validação como acessada. É conservador (superestima exposição) e igual na CLI; a correção é do dono do journal.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-a390842b020a` (retornos `plus-a730c36fe889` e anteriores). Use base de teste: campanhas, tentativas e acessos ficam permanentes no journal.

Evidência:
- 66 testes focados (Plus e T13.4), com o novo `test_pattern_campaign_flow_follows_the_t134_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: fluxo inteiro pela tela; fontes, campanha, tentativa, status, recibos e HTML iguais à CLI.

Matriz de paridade: 76/548 verdes.

Pendências de Validar e comparar:
- pares de preset (`paired-*`), campanha operacional, matriz de lotes e mapas de calor (dependem da linha #435);
- ações do painel vivo;
- carteira de campeões e curadoria (fora da base desta pilha);
- atalho "Validar estratégias..." do detalhe do robô.

Pendências do Compor continuam as do PR452. Depois: Qualificar.

## MT5 Plus — Validar e comparar: matriz de resultados (PR456), 09/12/2026

PR456, **rascunho** com base em `tarefa/mt5-plus-campanhas` (pilha #441 → #456, todos rascunho). Branch `tarefa/mt5-plus-matriz-resultados`; código em `a730c36`, e o commit seguinte só registra matriz de paridade, §18.2.1r, roadmap, plano e este handoff. Sem negociação.

O que funciona em Laboratório › Validar e comparar › **Matriz de resultados**:
- escolher o robô e ver ativo × TF com a situação, o PF e as operações da execução mais recente de cada combinação;
- clicar numa célula para ver operações, PF, resultado, período, origem do número e veredito;
- **Onde este robô deu positivo** (aprovadas e promissoras);
- **Baixar painel HTML**, a fotografia de `mt5x panel`.

Só leitura, pelo `robots.matrix`; o catálogo é lido na hora, como a CLI. As ações do painel vivo seguem no MT5 Extração.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-a730c36fe889` (retornos `plus-75de201cee1b` e anteriores).

Evidência:
- 72 testes focados (Plus, matriz e painel), com o novo `test_results_matrix_and_panel_follow_mt5x_panel`.
- QA da release pelo launcher, base sintética privada com 12 backtests e vereditos gravados pela CLI, Brave headless: matriz, contagens e HTML iguais aos de `mt5x panel`.

Matriz de paridade: 69/548 verdes.

Pendências de Validar e comparar:
- ações do painel vivo (backtest, bateria, resample, especificações, atualizar, parar tudo);
- campanha operacional com variantes, matriz de lotes e mapas de calor (dependem da linha #435);
- campanhas de padrões T13.4 (`pattern-*`) e pares de preset (`paired-*`);
- carteira de campeões e curadoria (fora da base desta pilha);
- atalho "Validar estratégias..." do detalhe do robô.

Pendências do Compor continuam as do PR452. Depois: Qualificar.

## MT5 Plus — Validar e comparar: campanhas por ativos × TFs (PR455), 09/12/2026

PR455, **rascunho** com base em `tarefa/mt5-plus-experimentos` (pilha #441 → #455, todos rascunho). Branch `tarefa/mt5-plus-campanhas`; código em `75de201`, e o commit seguinte só registra matriz, §18.2.1q, roadmap, plano e este handoff. Sem negociação.

O que funciona em Laboratório › Validar e comparar › **Campanhas**:
- **Preparar plano:** robô, ativos (ou Todos da base), TFs (ou Todos) e janela; congela um snapshot por ativo × TF elegível e mostra cada exclusão com motivo;
- **Executar plano** depois de confirmar a assinatura; **Parar** não começa novos testes; **Retomar plano** continua pelo checkpoint sem recalcular;
- **Comparar resultados** com a matriz do lote e **Baixar comparação HTML**;
- **Planos salvos** para reabrir.

Mesmos serviços de `mt5x robots backtest-plan/-show/-run/-compare`. Só robôs Python executam aqui; o Tester nativo (MQL5) segue no MT5 Extração.

**Achado:** a campanha "operacional" com variantes, a matriz de lotes e os mapas de calor do Tk (`robots/campaign*.py`, `laboratory/campaign_*`, `ui/campaign*.py`) existem só na linha do Pilar Operacional (#435, branch `tarefa/pilar-operacional-evidencia-presets`), fora de `master` e da base desta pilha. Entram no Plus depois que aquela linha for integrada.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-75de201cee1b` (retornos `plus-c71761ee3be3` e anteriores).

Evidência:
- 134 testes focados (Plus, plano de TFs, comparação de escopo, Tk do plano), com o novo `test_campaign_plan_preview_run_resume_and_compare_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: prévia, execução, comparação e HTML iguais à CLI; a CLI retomou o mesmo lote pelo checkpoint.

Matriz: 64/548 verdes.

Pendências de Validar e comparar:
- campanha operacional com variantes, matriz de lotes e mapas de calor (dependem da linha #435);
- campanhas de padrões T13.4 (`pattern-*`) e pares de preset (`paired-*`);
- matriz ativo × TF × robô (`robots.matrix.build`, o `mt5x panel`);
- carteira de campeões e curadoria;
- atalho "Validar estratégias..." do detalhe do robô.

Pendências do Compor continuam as do PR452. Depois: Qualificar.

## MT5 Plus — Validar e comparar: experimentos (PR454), 09/12/2026

PR454, **rascunho** com base em `tarefa/mt5-plus-validar-triagem` (pilha #441 → #454, todos rascunho). Branch `tarefa/mt5-plus-experimentos`; código em `c71761e`, e o commit seguinte só registra matriz, §18.2.1p, roadmap, plano e este handoff. Sem negociação.

O que funciona em Laboratório › Validar e comparar › **Experimentos**:
- protocolos e, por protocolo, pedidos, dados e reserva, padrões, protocolo congelado e eventos (as abas do Registro de estudos do Tk);
- **Novo protocolo:** Sugerir janelas (60/20/20) → Congelar snapshots e montar rascunho (`laboratory freeze`) → revisar o JSON → Registrar protocolo;
- **Novo pedido:** estratégia, risco, papel, finalidade e motivo de descarte, com a composição BASE editável;
- **Avaliar / Entregar resultado:** uma avaliação por vez; o journal registra o acesso antes;
- **Registrar acesso** à reserva, com confirmação.

Tudo pelos serviços de `mt5x experiments`; o journal não aprova estatística nem qualifica reserva final.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-c71761ee3be3` (retornos `plus-f9ad2a0762e0` e anteriores). Use uma base de teste: protocolo, pedidos e acessos ficam gravados de forma permanente no journal.

Evidência:
- 121 testes focados (Plus, experimentos, CLI), com o novo `test_experiments_draft_create_request_evaluate_access_and_status_follow_the_cli`.
- QA da release pelo launcher, base sintética privada e Brave headless: rascunho, protocolo, pedido, avaliação, acesso e status iguais à CLI; snapshot do treino igual ao do `laboratory freeze`.

Matriz: 58/548 verdes.

Pendências de Validar e comparar:
- campanhas de padrões T13.4 (`pattern-*`) e pares de preset (`paired-*`);
- campanhas com prévia e checkpoint;
- matriz ativo × TF × robô;
- carteira de campeões e curadoria;
- atalho "Validar estratégias..." do detalhe do robô.

Pendências do Compor continuam as do PR452. Depois: Qualificar.

## MT5 Plus — Validar e comparar: triagem A/B/C (PR453), 09/12/2026

PR453, **rascunho** com base em `tarefa/mt5-plus-compor-presets` (pilha #441 → #453, todos rascunho). Branch `tarefa/mt5-plus-validar-triagem`; código em `f9ad2a0`, e o commit seguinte só registra matriz, §18.2.1o, roadmap, plano e este handoff. Sem negociação.

O que funciona em Laboratório › **Validar e comparar**:
- **Triagem (Filtros A e B)** por timeframe e símbolos (vazio = todos com dados), com o detalhe dos critérios por ativo;
- **Validar (Filtro C)** em segundo plano, com andamento e **Parar validação** (para entre combinações; as já validadas ficam gravadas);
- matriz dos **vereditos gravados** ativo × estratégia, com detalhe (critérios, fora da amostra, Monte Carlo, janelas, parâmetros);
- **Baixar relatório HTML**, o mesmo de `mt5x report`.

A validação grava em `_strategy_validation`, como `mt5x validate` e o Tk; a triagem passa a citar o veredito. `research.report_html` é a fonte única do HTML do relatório.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-f9ad2a0762e0` (retornos `plus-38f886fea71b` e anteriores). O Tk abre em D1; escolha o timeframe com dados.

Evidência:
- 99 testes focados (Plus, CLI de estratégias, triagem, validação), com dois novos: paridade com `screen/validate/report` e validação única e cancelável.
- QA da release pelo launcher com base sintética privada e Brave headless: triagem, Filtro C e relatório iguais à CLI; Parar interrompeu após 1 de 33 combinações.
- O gráfico do Analisar não mudou; benchmark não repetido.

Matriz: 51/548 verdes.

Pendências de Validar e comparar:
- registro de experimentos (reserva, embargo, tentativas);
- campanhas com prévia e checkpoint;
- matriz ativo × TF × robô;
- carteira de campeões e curadoria;
- atalho "Validar estratégias..." do detalhe do robô.

Pendências do Compor continuam as do PR452. Depois: Qualificar.

## MT5 Plus — Compor: presets Default e Manual (PR452), 09/12/2026

PR452, **rascunho** com base em `tarefa/mt5-plus-execucao-vinculada` (pilha #441 → #452, todos rascunho). Branch `tarefa/mt5-plus-compor-presets`; código em `706019d`, e o commit seguinte só registra matriz, §18.2.1n e este handoff. Sem negociação.

O que funciona em Laboratório › **Compor**:
- escolher Expert e Ativo/TF; os Experts fora do perfil aprovado mostram o motivo;
- **Abrir presets**, que cria o Default do contexto como o Tk;
- Detalhe, com composição e `.set`;
- **Comparar A × B** antes de aplicar;
- **Baixar pacote** (`.set` + manifesto), com janela e depósito opcionais.

`native_adapter_profile` agora mora em `composition/profiles.py`, e `export_preset` delega a `export_package`: uma fonte para Tk e API.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-38f886fea71b` (retornos `plus-706019dcff20`, `plus-a794ea45b920` e anteriores). A lista vem do `[ROBOTS] library_dirs` da sua configuração e só abre Experts numa revisão HADOUKEN aprovada.

**Atenção:** o checkout compartilhado do HADOUKEN (`1146fdc`) não corresponde a nenhuma revisão aprovada. O QA usou `51358a16` (S09 2.13) extraído por `git archive`.

Evidência:
- 195 testes (focados + suítes de preset e percurso Tk).
- QA da release pelo launcher: elegibilidade, abrir, detalhe, comparação e pacote byte a byte igual ao "Exportar pacote" do Tk.
- Benchmark na mesma release.

Matriz: 44/548 verdes.

CI do Windows (falha preexistente, corrigida neste lote):
- `test_ui_macro_capture::test_macro_periods_are_drawn_as_category_bands_not_numeric_signals` falhava com `MemoryError` (teto fixo de 1024 MiB de RSS) já no `master` `eff10e3`.
- Causa: análises vinculadas usavam teto fixo de memória do processo, que um processo de teste já carregado ultrapassa antes de começar.
- Correção `4c98872` (PR448): `producer_jobs.process_memory_budget_mb()` (RSS atual + 256 MiB, entre 1 e 8 GiB) em macro, vínculos, séries do Laboratório, estudos do Plus e `protocol_evaluate`. Regressão com RSS de 1,5 GiB em `test_linked_sources_freeze_and_reproduce_like_cli_links`.
- Propagada por merges: PR449 `a48d2f0`, PR450 `e0aabf7`/`5b7d316`, PR451 `97f5973`, PR452 `38f886f`; 100 testes focados no topo. Checks dos novos SHAs aguardam a execução do CI.
- Local, `test_ui_laboratory_series::test_chart_maximize_restore…` (710 × 750) falha também na base `312ea34` sem mudanças: geometria do gerenciador de janelas deste host; passa no CI.

Pendências do Compor:
- editar campos por perfil (lotes, parciais, temporal, sessão, cooldown);
- Salvar revisão e Salvar como Manual;
- Renomear e Importar Manual;
- Backtest e Replay nativos (terminal) e consultar resultados.

Depois disso: Validar e comparar (triagem A/B/C, experimentos, campanhas) e Qualificar.

## MT5 Plus — execução vinculada ao candle (PR451), 09/12/2026

PR451, **rascunho** com base em `tarefa/mt5-plus-protocolo-candle` (pilha #441 → #451, todos rascunho). Branch `tarefa/mt5-plus-execucao-vinculada`; código em `a794ea4`, e o commit seguinte só registra matriz, §18.2.1m e este handoff. Sem negociação.

O que funciona em Laboratório › Analisar › Candle:
- **Listar execuções:** as 50 mais recentes.
- **Analisar o snapshot desta execução:** o snapshot congelado do backtest (`analyze --manifest`).
- **Salvar e vincular a execução:** os eventos do motor, SL/TP iniciais e o capital aparecem no candle; o recibo é baixável; o HTML traz a execução.
- **Cronologia das fontes:** páginas de 50.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-a794ea45b920` (retornos `plus-4e38e417111b` e anteriores). É preciso um backtest gravado na base: Robôs › Backtest no MT5 Extração, ou `backtest` na CLI.

Evidência:
- 95 testes focados, com os testes de execução do serviço.
- QA da release com backtest real do motor sobre base sintética, byte a byte igual à CLI em:
  - `analyze --manifest`;
  - `execution-link`;
  - `candle --execution`;
  - `report --execution`.
- Mesmo recibo depois de relançar a API.
- Benchmark na mesma release.

Matriz: 42/548 verdes.

Pendências:
- coleta econômica e Super ATR;
- cancelar cálculos longos pela tela;
- GPU visível, Windows físico, terminal real e DEMO.

## MT5 Plus — protocolo registrado e candle (PR450), 09/12/2026

PR450, **rascunho** com base em `tarefa/mt5-plus-pares-relatorio` (pilha #441 → #450, todos rascunho). Branch `tarefa/mt5-plus-protocolo-candle`, com dois commits de código:
- `4e38e41`: protocolo, recibo e candle;
- o commit do scanner: comandos da CLI declarados em laço.

O último commit só registra matriz, §18.2.1l e este handoff. Sem negociação.

O que funciona em Laboratório › Analisar, com um estudo gravado aberto:
- **Protocolo registrado:** Modelo ou Carregar JSON…, Registrar, chave e Avaliar. Admissão e acesso vão para o ledger; os resultados vêm com Bonferroni e estabilidade.
- **Exportar relatório HTML com a avaliação.**
- **Candle:** índice ou duplo clique no gráfico.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-4e38e417111b` (retornos `plus-eefa4d674c1d`, `plus-ce21fa0d778e` e anteriores). A avaliação grava no ledger da base aberta: use base de teste.

Evidência:
- 95 testes focados (2 PostgreSQL no CI), com os testes do protocolo do serviço.
- QA da release pelo launcher, com paridade com a CLI:
  - `protocol-register` e `protocol-evaluate`;
  - `report --evaluation`, byte a byte;
  - `candle`.
- Recibo lido depois de relançar a API.
- Benchmark na mesma release.

Matriz: 37/548 verdes. O scanner achou mais 4 comandos da CLI declarados em laço.

Pendências:
- execução vinculada ao candle;
- coleta econômica e Super ATR;
- cancelar avaliação ou pares pela tela;
- avaliação com sessões suficientes (base de QA maior ou dados reais);
- GPU visível, Windows físico e terminal real.

## MT5 Plus — pares da análise, relatório HTML e snapshot importado (PR449), 09/12/2026

PR449, **rascunho** com base em `tarefa/mt5-plus-fontes-vinculadas` (pilha #441 → #449, todos rascunho). Branch `tarefa/mt5-plus-pares-relatorio`; código em `eefa4d6`, e o commit seguinte só registra matriz, §18.2.1k e este handoff. Sem negociação.

O que funciona em Laboratório › Analisar, com um estudo gravado aberto:
- **Pares da análise:** todos os pares por defasagem, em páginas de 100, com a estabilidade em 4 blocos (como `laboratory crossings`);
- **Exportar relatório HTML:** como `laboratory report`;
- **Fontes vinculadas › Importar e vincular snapshot…:** pacote exportado de outra base.

`datasets.import_snapshot` agora delega a `import_snapshot_text`, uma mudança pequena no serviço canônico; os 344 testes das 16 suítes que usam a importação passaram.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-eefa4d674c1d` (retornos `plus-ce21fa0d778e`, `plus-74b4f5e3cbcf` e anteriores).

Evidência:
- 125 testes focados + 344 das suítes de snapshot.
- QA da release pelo launcher: crossings e HTML iguais à CLI, 256 pares paginados, snapshot importado e vinculado, persistência depois de relançar a API.
- Benchmark na mesma release.

Matriz: 31/544 verdes (+7).

Pendências:
- registrar e avaliar protocolo (ledger);
- aba Candle com execução vinculada;
- coleta econômica, Super ATR e recibos no HTML;
- cancelar o cálculo dos pares, que hoje é limitado a 120 s pelo serviço;
- GPU visível, Windows físico e terminal real.

## MT5 Plus — fontes vinculadas no Analisar (PR448), 09/12/2026

PR448, **rascunho** com base em `tarefa/mt5-plus-fatos-gravados` (pilha #441 → #448, todos rascunho). Branch `tarefa/mt5-plus-fontes-vinculadas`; código em `ce21fa0`, e o commit seguinte só registra matriz, §18.2.1j e este handoff. Sem negociação.

O que funciona: em Laboratório › Analisar › **Fontes vinculadas**:
- buscar e paginar séries armazenadas;
- descrever a associação e escolher a perspectiva (recebimento ou publicação);
- vincular e retirar.

Calcular congela as fontes como `laboratory analyze --links`. Conferir refaz a análise vinculada pelos manifests congelados (antes recusava), e os pulsos da fonte aparecem como pontos.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-ce21fa0d778e` (retornos `plus-74b4f5e3cbcf`, `plus-69ce58e6f071` e anteriores). Numa base sem fontes, a busca diz "Nenhuma série armazenada com esse termo".

Evidência:
- 101 testes focados (2 PostgreSQL no CI).
- QA da release pelo launcher: byte a byte igual a `--links`, Conferir igual, reaberto depois de relançar a API, páginas, Retirar e outro ativo recusado.
- Benchmark na mesma release.

Matriz: 24/544 verdes (+4).

Pendências:
- Importar e vincular snapshot, Coletar fonte econômica, Materializar Super ATR, matriz de pares/protocolo, aba Candle e relatório HTML do diálogo de fontes;
- QA com fonte real (Menções/macro coletadas);
- GPU visível, Windows físico e terminal real.

## MT5 Plus — fatos gravados no Analisar (PR447), 09/12/2026

PR447, **rascunho** com base em `tarefa/mt5-plus-medicao-roadmap` (pilha #441 → #447, todos rascunho). Branch `tarefa/mt5-plus-fatos-gravados`, com o código em dois commits:
- `7a07517`: fatos gravados, `--stored-feature`;
- `74b4f5e`: estudo novo não herda o título do estudo aberto, um defeito presente desde o PR442.

O commit seguinte só registra matriz, §18.2.1i e este handoff. Sem negociação.

O que funciona:
- em Laboratório › Analisar › Indicadores › **Fatos gravados na base**, marcar versões gravadas; elas são congeladas no snapshot com a disponibilidade declarada, sem recálculo;
- aviso de canais armazenados;
- os fatos aparecem na identidade e nas revisões;
- Salvar, reabrir, Conferir, Exportar e Abrir análise… funcionam igual aos outros estudos.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-74b4f5e3cbcf` (retornos `plus-69ce58e6f071`, `plus-2b424251b926` e anteriores). Numa base sem fatos, a lista diz "Nenhuma versão gravada nesta base". Para gravar fatos de verdade: `analytics features materialize` sobre barras derivadas por sessão, a partir de M1.

Evidência:
- 89 testes focados (2 PostgreSQL no CI).
- QA da release pelo launcher: byte a byte igual a `--stored-feature`, Conferir 3/3, M5+M15 com fato só em M5, títulos.
- Regressões de comparação, anotações e benchmark na mesma release.

Matriz: 20/544 verdes. As notas de `cli:laboratory analyze` e `cli:laboratory freeze` foram atualizadas.

Pendências:
- fontes vinculadas (`--links`) no Analisar;
- QA dos fatos pelo percurso real de materialização (exige M1);
- GPU visível, Windows físico e terminal real.

## MT5 Plus — primeiro desenho medido e ligação ao roadmap (PR446), 09/12/2026

PR446, **rascunho** com base em `tarefa/mt5-plus-comparacao-estrategias` (pilha #441 → #446). Branch `tarefa/mt5-plus-medicao-roadmap`. Este PR não muda o produto:
- `scripts/benchmark_plus_quadros.py` mede o primeiro desenho com cache limpo e quente;
- §18.2.1h registra onde vai o tempo;
- `PLANO_DE_TRABALHO.md` (uma linha no painel) e `ROADMAP.md` (item 18) ligam as fases do Plus aos donos e gates da tabela §18, sem fila paralela.

Achados:
- o primeiro desenho numa página nova custa 81–144 ms por quadro (criação de painéis e canvas, rasterizados por software no headless), e o segundo 57–79 ms;
- o cache não muda o resultado;
- a maior parte do clique → pintado é a reabertura no servidor (~300–400 ms): `datasets.load` conferindo os snapshots, com ~156 ms em `data_eligibility._finite`. Essa otimização é candidata no serviço canônico (dono Dados/analytics), fora do Plus.

Como reproduzir: veja o cabeçalho de `scripts/benchmark_plus_quadros.py`. Num navegador visível com GPU, abra-o com `--remote-debugging-port` e perfil próprio e aponte a porta.

Próximo incremento elegível: medir no navegador visível com GPU e no Windows físico (exigem o proprietário); no código, fatos persistidos e fontes vinculadas no Analisar (`--stored-feature`, `--links`), seguindo §18.1.8.

## MT5 Plus — comparação de estratégias no Analisar (PR445), 09/12/2026

PR445, **rascunho** com base em `tarefa/mt5-plus-anotacoes-vista` (PR444 → PR443 → PR442 → PR441 → `master`, todos rascunho). Branch `tarefa/mt5-plus-comparacao-estrategias`. O código está em `22a415d`; a release `plus-69ce58e6f071` foi feita de `69ce58e`, que tem o mesmo código e só difere nos registros. O commit seguinte só registra matriz, §18.2.1g e este handoff. Sem negociação.

O que funciona: em Laboratório › Analisar › Timeframes e estratégia, marcar "Comparar outras estratégias" (como `laboratory analyze --compare`). A tela mostra:
- uma tabela por estratégia e TF com parâmetros, aquecimento, intenções de compra/venda, cobertura, elegibilidade e diagnóstico;
- a concordância sem defasagem entre estratégias do mesmo TF;
- os avisos do relatório: intenções, não trades, fills, custos nem PnL.

Salvar, reabrir, Conferir, Exportar e Abrir análise… funcionam igual aos outros estudos.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-69ce58e6f071` (retornos `plus-2b424251b926`, `plus-9313dec59c88` e anteriores). Fluxo: série QAWIN M5 → M15 → Estratégia `ema_atr` com `{"fast":10}` → marcar Donchian e BB/RSI → Calcular → Salvar → recarregar → Conferir.

Evidência:
- 75 testes focados (2 PostgreSQL no CI), com 2 testes novos da comparação.
- QA da release pelo launcher: relatório byte a byte igual a `laboratory analyze --compare`, Conferir igual em 10 canais, reabertura depois de relançar a API e arquivo da CLI reaberto.
- Regressão das anotações e do benchmark na mesma release.

Matriz: 20/544 verdes. As linhas `cli:laboratory analyze` e Tk "Congelar e analisar" passam a citar a comparação.

Pendências: parâmetros editáveis por comparada; fatos persistidos e fontes vinculadas no Analisar; o primeiro desenho com página fria (§18.2.1e) e o arrasto em navegador com GPU; Windows físico.

## MT5 Plus — anotações editáveis e vista gravada (PR444), 09/12/2026

[PR444](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/444), **rascunho** com base em `tarefa/mt5-plus-estudo-multitf` (PR443 → PR442 → PR441 → `master`, todos rascunho). Branch `tarefa/mt5-plus-anotacoes-vista`, com o código em três commits:
- `eb674ce`: anotações, vista, exportar/abrir estudo e matriz;
- `2b42425`: desenho incremental;
- `7cd93a6`: posição por `transform`, para o pan não repintar a região.

`aba8772` e o commit seguinte só registram matriz, §18.2.1f e este handoff. Sem negociação.

O que funciona, em Laboratório › Analisar › Anotações, no formato de `laboratory study`:
- selecionar, arrastar para mover, arrastar a borda da região para redimensionar, sem arrastar o gráfico;
- teclado: setas, Alt+setas na região, Delete, Esc, `[` `]`, Ctrl+Z;
- vista (zoom) gravada e reaplicada;
- remover e restaurar série;
- Exportar estudo e Abrir estudo.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-2b424251b926` (retornos `plus-9313dec59c88`, `plus-e9c8a3d62477` e anteriores; `plus-eb674ce4efcb` é a build intermediária do QA antes do desenho incremental). Fluxo: reabrir um estudo salvo → Região (dois cliques) → desligar a ferramenta → arrastar o meio e a borda → setas → zoom → Salvar anotações → fechar e abrir de novo.

Evidência: 68 testes focados + 5 do modelo de anotações (2 PostgreSQL no CI). O QA da release pelo launcher (§18.2.1f) cobriu:
- mover, redimensionar e o teclado;
- relançar a API e reabrir com anotações, série removida e vista;
- exportar → `laboratory study` rc 0 → Abrir estudo;
- revisão 1 reaberta depois da revisão 2;
- arrastar uma anotação a p95/p99 16,7/16,8 ms, contra 33,4 ms antes do `2b42425`.

Matriz: 20/544 verdes. O scanner passou a achar os botões do Tk declarados em tupla (+7, todas verdes). A linha-fantasma `…:command` saiu.

Pendências: toque, `view.cursor`, navegador visível com GPU, Windows físico. Próximo incremento: comparação de várias estratégias (`laboratory analyze --compare`) no Analisar, em branch nova sobre esta.

## MT5 Plus — Analisar com vários TFs, estratégia, anotações e abrir análise (PR443), 08/12/2026

[PR443](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/443), **rascunho** com base em `tarefa/mt5-plus-estudo-persistido` (PR442 → PR441 → `master`, todos rascunho). Branch `tarefa/mt5-plus-estudo-multitf`, código `1b7732a9661768fe89f890659cbf84c666d69e83` (três commits sobre `65d9940`); o commit seguinte só acrescenta matriz, §18.2.1c, este registro, o teste PostgreSQL ampliado e `scripts/benchmark_plus_quadros.py`. Sem negociação.

O que funciona, em Laboratório › Analisar:
- outros TFs gravados do mesmo ativo e uma estratégia do registro;
- anotações LAB-08 por clique (linha horizontal/vertical, região, nota), ocultar série, desfazer e **Salvar anotações** (por revisão, formato aceito por `laboratory study`);
- **Abrir análise…** de arquivo JSON do Tk, da CLI ou da prévia.

A prévia passa a revalidar JS/CSS a cada carga.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-9313dec59c88` (retornos `plus-e9c8a3d62477`, `plus-1b7732a96617`, `plus-2caf42b4f331`, `plus-ab8414240adb` e `plus-7cb1e55b8b28`). Fluxo: Dados → Estudar no Laboratório → marcar M15 e uma estratégia → Calcular → Salvar → Anotar → Salvar anotações → recarregar.

Evidência: 121 testes focados. O QA pelo `run.sh --plus` com base sintética privada cobriu:
- estudo `est_abb6f09e08ed1ba1` reaberto após relançar a API, com as anotações e a série oculta;
- relatório idêntico ao de `laboratory analyze --strategy ema_atr --out`;
- anotações aceitas por `laboratory study`;
- relatório da CLI importado com o mesmo `analysis_id`.

Matriz: 13/538 verdes (+2). Primeiro tempo de quadro (Chromium headless, §18.2.1c): repouso p95 16,8 ms; zoom e arrasto p95 16,7–16,8 ms e p99 ≈ 33 ms; picos de 100 ms ao desenhar o resultado e de 67 ms ao trocar de série; clique → quadro 0,8 ms.

Picos reduzidos (`e9c8a3d`, §18.2.1d), no mesmo cenário headless:
- desenho do resultado de 211 para 75–79 ms;
- reabrir de 111 para 66–68 ms;
- troca de série sem quadro acima de 50 ms (antes 66 ms).

Causas medidas: layout forçado pelas tabelas no quadro do gráfico, redimensionamento depois dos dados e JSON 60% maior que o necessário. O arrasto não melhorou de forma demonstrável.

Painéis por indicador e tabela interna do gráfico (`9313dec`, §18.2.1e):
- o mesmo indicador em vários TFs divide painel e escala: 7 painéis viram 4 no cenário;
- a mesma disposição de canais reaproveita painéis e séries;
- o CSS global de `td`/`tr:hover` deixou de atingir a tabela interna do gráfico. Ele criava faixas de ~34 px entre painéis, deixava os painéis de indicador com 53 px e cortava o eixo do tempo, inclusive no Operar;
- casas decimais por painel: ATR/close aparecia como `0.00`.

No A/B alternado (3 rodadas por versão), o quadro do resultado caiu de 111/<50/83 ms para 52/<50/57 ms, e reabrir deixou de ter quadro acima de 50 ms. Na release pelo launcher, a 1ª rodada com página fria ainda teve um quadro de 79 ms no resultado e um de 61 ms ao reabrir; a 2ª e a 3ª não tiveram quadro acima de 50 ms. Arrasto e roda ficaram em p95/p99 16,7/16,8 ms nas duas rodadas do benchmark.

O script do gráfico no arrasto custa 4–5 ms por quadro (p95 6–14 ms), antes e depois. Os quadros de 33 ms que aparecem em algumas rodadas são rasterização por software (SwiftShader) do headless. O headless com GPU (Vulkan) derrubou o processo de GPU neste host.

Pendências:
- **Tempo de quadro na mesa:** falta medir no navegador visível do proprietário e no Windows físico. O painel do navegador do app ficou oculto e o Claude in Chrome estava desconectado.
- **Desenho restante:** só na 1ª carga fria (resultado 79 ms). O arrasto precisa ser medido num navegador com GPU; no headless, o JavaScript já fica abaixo de um quadro.
- **Anotações:** mover ou redimensionar arrastando; zoom gravado na vista.
- **Comparação de várias estratégias** (`--compare`), fatos persistidos e vínculos na tela.
- **Matriz:** o scanner não inventaria os botões do Tk declarados em tupla (`ui/laboratory_series.py:454`, anotações), então essas ações ainda não têm linha própria.
- PostgreSQL local, terminal real e Windows físico.

Checkout compartilhado intacto em `tarefa/pilar-operacional-evidencia-presets`/`831f8ba`; snapshot limpo fora do repositório e índice Git isolado, como no PR442. `tarefa/mt5-plus-estudo-multitf` acrescentada a `review_branches`.

## MT5 Plus — estudo do Laboratório persistido e verificável (PR442), 08/12/2026

[PR442](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/442), **rascunho** com base em `tarefa/mt5-plus-leitura` (PR441, que continua rascunho para `master`). Branch `tarefa/mt5-plus-estudo-persistido`, código `2caf42b4f3312c1ca365a28b4718f4a69424dd77` sobre `3c759a7`; o commit seguinte só acrescenta matriz, especificação (§18.2.1b), este registro e o teste PostgreSQL. Sem negociação.

O que funciona: Dados › **Estudar no Laboratório** abre Laboratório › **Analisar** com a série (ativo, TF, barras, início/fim, tabela, relógio) e o gráfico da base no mesmo contexto. **Calcular estudo** congela as últimas N barras (`laboratory.service.capture_selection`) e roda `service.analyze`, o mesmo cálculo do Tk, da CLI e do SDK. A tela mostra etapa, **Interromper**, parâmetros, versão, aquecimento, fonte, qualidade e estado por barra. **Salvar** grava em `_mt5p_studies` (aditiva) o relatório igual ao de `analyze --out`. **Reabrir** traz estado explícito: íntegro, fonte ampliada/revisada/removida, fórmulas alteradas, incompatível. **Conferir** recalcula pelo serviço canônico. **Exportar JSON** devolve o arquivo da CLI. Resultado diferente no mesmo estudo vira revisão nova.

Como testar: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-2caf42b4f331` (retornos `plus-ab8414240adb` e `plus-7cb1e55b8b28` preservados). Fluxo: Dados → Estudar no Laboratório → Calcular → Salvar → recarregar → Conferir.

Evidência: 117 testes focados no Jupiter. O QA pelo `run.sh --plus` da release, com `config.ini` e SQLite sintéticos privados e terminal ausente, cobriu:
- estudo `est_6db543a97eeab95f` (QAWIN M5, 500 barras, RSI 14 + ATR/close 14), calculado em 0,44 s no servidor;
- reaberto após recarregar e após encerrar e relançar a API, com `fonte_ampliada` ao gravar 6 barras novas;
- Conferir igual;
- relatório exportado byte a byte igual a `laboratory analyze --out` com o mesmo manifesto `906c1d6c…` e corte `2026-12-08T16:19:33+00:00` (`analysis_id` `e181088915e8…`);
- QACURTO com cobertura insuficiente, série lembrada ausente, troca rápida e Interromper.

Doctor offline: 16 OK/2 avisos/0 falhas. Matriz: 11/538 verdes (+8: Analisar do inventário ×2, Congelar e analisar, Cancelar análise ×2, Exportar JSON, `laboratory freeze`, `laboratory analyze`). CI do PR442: consultar por SHA; só declarar aprovado com o resultado do SHA da ponta.

Pendências: tempo de quadro p95/p99 e clique até pixel (o painel do navegador ficou oculto no QA, então `requestAnimationFrame` foi estrangulado e o número não vale); PostgreSQL local (o teste novo roda no job PG do CI); Windows físico; terminal real; benchmark. Escopo do Analisar no Plus: uma série/TF e indicadores do registro. Vários TFs, estratégias, fatos persistidos, vínculos, notas e regiões (LAB-08) e "Abrir análise…" de arquivo seguem no MT5 Extração. `docs/PLANO_DE_TRABALHO.md` e `docs/ROADMAP.md` desta branch ainda não têm entrada do MT5 Plus; o checkout compartilhado tem edições locais da outra tarefa nesses arquivos.

Checkout compartilhado: continua em `tarefa/pilar-operacional-evidencia-presets`/`831f8ba` com o WIP da outra tarefa intacto. Este incremento usou snapshot limpo exportado de `3c759a7` fora do repositório e índice Git isolado, sem troca de branch. Registro central: `tarefa/mt5-plus-estudo-persistido` acrescentada a `review_branches`.

Próximo incremento: Analisar com vários TFs e uma estratégia (mesmo `service.analyze`), notas/regiões do estudo (LAB-08, `laboratory/annotations.Study` amarrado ao `analysis_id`) e "Abrir análise…" de arquivo, com tempo de quadro medido em navegador visível.

## MT5 Plus — prévia sem negociação (PR441), 08/12/2026

[PR441](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/441), **rascunho** para `master`, branch `tarefa/mt5-plus-leitura` sobre `eff10e3` (merge da especificação, PR440). Código revisado na ponta `ab8414240adba2b04a978b7775e40cf24907c21a`; este registro é um commit só de documentação sobre ela. Escopo sem negociação: nenhuma rota envia, altera ou cancela ordens; a sincronização grava deals em `_mt5p_account_deals`. Boleta, executor, controle de robôs e conta real ficam para etapas próprias. Registro detalhado: §18.2.1 e §18.2.1a de `docs/propostas/MT5_PLUS_ESPECIFICACAO.md`.

CI do run 48013544768 em `ab84142`, consultado às 07:54 UTC de 08/12: PostgreSQL, lint dos instaladores e instaladores Linux e Windows **passaram**; `Testes (ubuntu-latest)` e `Testes (windows-latest)` ainda **rodavam** o pytest (no PR440 levaram cerca de 50 min e 2h10). Só declarar a suíte aprovada com o resultado associado ao SHA da ponta. CI Windows não é Windows físico.

Local: 56 testes focados (`test_mt5_plus_*`, `test_no_order_send`) passaram num snapshot limpo de `ab84142`. A suíte completa não rodou no Jupiter: o Fôlego respondeu "wait" (RAM abaixo da reserva e paginação). As 22 falhas da tentativa anterior foram classificadas como de ambiente (carga) ou do checkout misturado com outra tarefa; nenhuma em arquivo tocado pela branch. QA pelo `run.sh --plus` da release, com base e configuração sintéticas: terminal indisponível, troca de ativo/TF com resposta atrasada descartada, Performance e Calendário com histórico completo e incompleto, 11 telas, temas, Dados → gráfico → estudo mantido após recarregar, encerramento.

Prévia: atalho `mt5-plus.desktop` → `plus-development` → `releases/plus-ab8414240adb`; retorno `releases/plus-7cb1e55b8b28` preservado. Checkout do App segue em `tarefa/pilar-operacional-evidencia-presets`/`831f8ba` com o WIP dessa tarefa intacto (36 rastreados alterados). Os 43 arquivos não rastreados do Plus que tinham ficado nele foram removidos por caminho, cada um conferido byte a byte com `ab84142` antes da remoção; nenhum divergia. Diretórios que ficaram só com caches ignorados não foram apagados.

Evidência pendente: leitura e sincronização com terminal MT5 real (só FakeMT5 até aqui); conferência do relógio do Calendário (`time` do deal tratado como relógio do servidor) num terminal real; conferência com o relatório do MT5 (§14.4); Windows físico; benchmark. Paridade: 3 de 538 linhas verdes, todas com evidência E2E; as demais seguem pendentes e só sobem com percurso ponta a ponta.

Próximo incremento: percurso **Dados → gráfico → estudo persistido → resultado verificável**, reaproveitando os serviços atuais (inventário, registro de indicadores, Laboratório/`trade_analytics`), com resultado comparável ao do app atual e marcação na matriz de paridade só das linhas cobertas.

## PR302 — corretivo do CI em 08/11/2026

Owner: **Recursos/Dados**, tarefa **T20.30-HOST1-DRIVE**, limitada a SQLite/uma conta. Na ponta remota `9d55fb50b00861f35e0617c9ccd2273ade471a52`, o CI 42400089570 falhou em `Testes (ubuntu-latest)` e `Testes (windows-latest)`; PostgreSQL, lint e os dois instaladores passaram. Logs confirmam: Ubuntu não tinha `.venv` ao chamar `run.sh`; Windows tentou executar `run.sh` e usou nome SQLite com `?` (inválido no Windows).

Corretivo para revisão: `.github/workflows/ci.yml` cria `.venv` com acesso às dependências previamente instaladas e executa `bootstrap configure --non-interactive --skip-credentials --no-doctor` antes de `pytest`. `tests/test_drive_security.py` seleciona `run.bat --cli` via `cmd.exe` no Windows e `run.sh --offline --cli` no Linux; o teste SQLite usa `a#b%c space.db` e comprova a leitura do registro `id=7` no snapshot. O `run.bat` existente não mudou; a transmissão efetiva de argumentos com espaço e `%` depende do novo Windows CI.

O recorte de código foi comparado com o SHA da PR: dois arquivos afetados; as duas regressões diretas passaram de novo no Linux em 08/11 (`2 passed`, `18 deselected`). Da passagem técnica anterior: regressão conjunta de sete módulos `104 passed` em 39,42 s, ShellCheck aprovado, doctor offline `16 OK/2 avisos/0 falhas`, YAML e bootstrap conferidos. Esses resultados locais não qualificam Windows físico, OAuth/Drive real, PostgreSQL do Drive, MT5 nem negociação. A nova execução do CI somente poderá ser declarada aprovada após resultados associados ao SHA publicado.

Checkout principal preservado em `codex/launcher-classes`/`550b6d5` com alterações de outras frentes. O incremento da PR302 deve usar índice Git isolado sobre a ponta remota, sem stage global, troca de branch ou nova árvore de trabalho; publicar somente o corretivo e as atualizações específicas desta passagem. Não atualizar a prévia do proprietário com a branch do Drive antes dos aceites correspondentes. Depois de estabilizar a PR302, próximo incremento autorizado em PR independente: **múltiplas contas Drive**, com identidades estáveis, cofres isolados, seleção explícita, confirmação da identidade antes do envio e testes sintéticos.

## Drive — estabilização sintética de 07/11/2026

A [PR302](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/302) recebe somente correções do objetivo original de SQLite/uma conta: recuperação fora de argv/JSON/logs, entrada oculta, snapshot de Recursos reutilizado, estados separados de envio/checksum/restauração, identidade remota estável e retomada após interrupção. Falha conserva a última cópia boa e o preparo cifrado. Downloads acima de 70 MB são manuais e têm plano/conferência local; restauração confere SHA-256, contagens e integridade.

Baseline: 63 testes. Regressão integrada: 99 aprovados em 42,8 s; pico observado da árvore de processos 315,4 MiB; CPU 29,6 s usuário/3,2 s sistema. I/O informado pelo SO: 2.008 blocos de entrada/1.034.576 de saída (512 B). Ajuste final de erro do cofre: 28 testes focados aprovados, com sobreposição. ShellCheck passou; doctor offline: 16 OK/2 avisos/0 falhas. Launcher oficial Linux/Xvfb com série sintética: verificar → enviar → ensaiar restauração, zero erros de callback. Não é aceite OAuth/Drive real, CI do novo SHA, Windows físico, MT5/DEMO ou PostgreSQL.

Prévia efetiva conferida em 07/11: `650656fac67d` (PR300), 354 hashes sem divergência; retorno `57d13ee` preservado. O atalho não foi atualizado neste lote. HADOUKEN `d4d389e` preservado em branch; Safety `27b8599` detached.

Checkout do App continua em `codex/launcher-classes`/`550b6d5`, com WIP alheio preservado. A publicação Drive usa índice separado sobre o SHA remoto da PR302, sem transportar as outras frentes ou trocar a branch do checkout. A cópia local do WIP tem manifesto e hashes verificados; proteção independente pendente, pois a página privada registrada não está acessível nesta sessão. Btrfs permaneceu em 6.741 corrupções acumuladas; isso não diagnostica a causa dos reinícios. Nenhum scrub/reparo/limpeza foi executado.

Próximos incrementos, em PRs distintas e dependentes: contas múltiplas com identidade estável e cofre isolado; pacotes por ativo com inventário/dependências; reunião em QA com conflitos explícitos e consumidores existentes. O proprietário fará consentimento e testes reais só depois da aprovação sintética conjunta. Nenhum dado privado enviado.

## Integração no master e prévia — 04/11/2026

Master `784a252` (merge commits, sem force push) recebeu, em ordem, as PRs
207–208, 210–280, 283–291, 281 (C) e 282 (D). A árvore do master é idêntica
a `e2388d0`, cujo CI na PR282 passou em Ubuntu (32 min), Windows (2h13),
PostgreSQL, instaladores Linux/Windows e lint; PR279 (`af40d91`) também
passou em todas as plataformas. PR209 (pilha bd08b) não faz parte da cadeia
e segue draft na base original. Correções de Windows integradas: corrida de
`IntegrityError` no registro de definições SQLite e orçamento de memória do
fixture LAB por RSS do processo.

Prévia `~/.local/share/mt5x/releases/development-784a25210b04` (350 arquivos
com hash) ligada em `app-development`; recibo em `state/development-preview.json`.
O atalho oficial abriu a janela principal sem traceback e iniciou a ponte MT5
via Wine. PostgreSQL de teste local: contêiner `mt5x-test-pg` (postgres:16,
127.0.0.1:5432, volume próprio, unless-stopped, 512 MB); use
`MT5X_TEST_PG_URL` igual ao do CI para a suíte PG (118 aprovados localmente).

Pendentes, fora deste host ou dependentes do usuário: Windows físico, MT5/Tester
nativo, ensaio DEMO, aceite M1 com dados elegíveis reais, gates operacionais
E14, percurso manual de Séries LAB-01…10 e compilação/bateria do painel
`hdk_hadouken_painel`.

## Revalidação de GUI, Séries e composição — 04/11/2026

App E14 `0993ae7bdf2e3354afcccf45dd2a22069a8b460c` continua na PR279
draft; HADOUKEN `d4d389ee0800d209bdba48ab36e392e6907949a4` na PR84
draft e Safety `27b85992af4b10f4cd7687f370142ac88f515375` detached.
O manifesto mantém estes pins e `setup_development.py --plan` terminou sem erro;
o App declarado ali é o bootstrap `65e621a`, distinto do checkout E14 e da prévia.
A prévia segue em `57d13ee`. No run 41747563787 da PR279, Ubuntu,
PostgreSQL, instaladores Linux/Windows e lint passaram; Windows pytest ainda
executava na consulta de 04/11 01:40 UTC. Não há aceite Windows CI final.

GUI C: branch local `codex/gui-dependencias-inicializacao` em `b0733d9`,
base E14 `0993ae7`; código `bf38e4a`. O launcher oficial foi repetido na
fonte rebatida `13f6b97` em Linux/Xvfb com configuração e SQLite isolados:
janela aberta e `quick_check` OK com dependências presentes; ausência simulada
de `pandas` mostrou diálogo/instalador oficial sem criar banco ou instalar.
Cinco testes focados passaram e doctor offline deu 16 OK/2 avisos/0 falhas.
Recibo ampliado na própria branch C; arquivos temporários removidos.

LAB-10 D: branch local `codex/lab-series-monitor-geometry` em `802e5de`,
base de código C `13f6b97`. O módulo de UI de Séries passou nesta fonte em
Linux/Xvfb: 29 aprovados, 1 ignorado, 16 avisos de layout, 127,52 s.
A asserção confere a geometria negativa solicitada e ampliar/restaurar;
posição física em monitor esquerdo e percurso pelo atalho seguem pendentes.
C e D não têm branch remota/PR por causa da guarda central compartilhada;
os SHAs locais estão no registro central. Não foi feito merge, atualização da
prévia, ensaio DEMO ou Windows físico. Próximo: conferir o resultado Windows
da PR279, resolver a guarda para publicar incrementos separados e continuar
os gates funcionais LAB/P01–P07 e operacionais E14 por fonte exata.

## E14 — largura tardia da comparação no Windows CI — 03/11/2026

Na PR279, App `19627c3c74dc2efafc60b2e417f49fa93d3d71f6`, run
`41731727371`: Linux, PostgreSQL, instaladores e lint passaram; Windows
terminou com 4566 aprovados, 193 ignorados, 1 falha e cobertura 77,74%.
A falha única foi `test_themes_scales_metrics_and_narrow_window_keep_actions_reachable`:
TkAgg deixou canvas de 580 px numa página de 558 px após mudança de escala.
Um teste novo reproduziu o alargamento tardio no host antes da correção; o
`ScrollableContent` agora reaplica a largura visível quando o conteúdo muda.
Depois, 24 testes de componentes e comparação passaram no Linux/Xvfb; doctor
offline de desenvolvimento 16 OK/2 avisos/0 falhas. Corretivo
`3312ea3d2fc2c318836cf420e84f343c75f98761` publicado na mesma PR279;
SHA local, remoto e da PR confirmados. CI run `41747461167` estava na fila
no marco de publicação; Windows físico e percurso
pelo launcher desta tela seguem aceites separados. Nenhum contrato financeiro,
pin ou dado privado mudou. Próximo: conferir o CI e continuar
os gates E14; não declarar o check Windows aprovado antes do novo run.

## Composição e limites atuais — 03/11/2026

Raiz única `/home/misael/Projects/MT5X`: App `repos/app`, HADOUKEN
`repos/hadouken`, Safety `repos/safety`. App E14 `0993ae7`/PR279 draft,
HADOUKEN `d4d389e`/PR84 draft (fonte S09 2.13 `51358a1`) e Safety
`27b8599` detached/PR11 formam a composição de desenvolvimento; o preparo
oficial aceita os pins. A prévia instalada ainda é App `57d13ee` e não
contém o perfil 2.13 ou P01–P07. Os SHAs completos, PRs e próximos passos
estão no registro central `../.workspace/projects.json` e no manifesto do
App; textos datados abaixo descrevem fontes anteriores.

E14 S09 2.13: MetaEditor/Wine 0 erros e 0 avisos, 59 arquivos iguais; Tester
Linux/Wine e replay visual do mesmo pacote sintético conciliaram oito entradas,
sete ações, quatro alterações de TP pós-fill e a caixa. Recibo público em
`docs/evidencias/E14_POSTFILL_213_TESTER_REPLAY_20261103.json`; recibos privados
protegidos na página pessoal existente, ZIP SHA256
`2a8a6dff51b953a2bf8fe6f8c93904cad086d85ff0000163d004d61c96547080`.
No SHA anterior `19627c3`, Windows CI falhou só no gráfico estreito, com 4566
testes aprovados; Linux e demais jobs passaram. O corretivo está em `3312ea3`,
e os checks da ponta documental `0993ae7` tinham PostgreSQL, instaladores e
lint aprovados; Ubuntu/Windows ainda executavam na consulta de 04/11 00:50 UTC.
Não houve DEMO ao vivo,
netting, Windows físico nem liberação do perfil operacional.

P00–P07 foram recompostos em branches locais separadas sobre E14, com LAB-03
local dependente de P07. Os testes de padrões/Séries na composição LAB-03
terminaram com 79 aprovados, três ignorados e uma falha já reproduzida na
asserção de monitor negativo herdada da base E14 neste host XWayland de um
monitor. A branch isolada LAB-10 `8822d25`, baseada em GUI C `13f6b97`,
corrige essa asserção; a fonte anterior passou 29 testes de Séries/1 ignorado,
e a fonte rebatida passou seis testes focados; falta integrar os aceites entre
PRs. O fluxo P01–P07 permanece exploratório: CI, fonte real elegível,
PostgreSQL da campanha, Windows físico e aprovação M1 seguem abertos.
Na cadeia rebatida sobre `0993ae7`, 51 testes focados de P01–P07/GUI de
padrões passaram em Linux/Xvfb. `MT5X_TEST_PG_URL` não está configurada neste
host; os dois testes PostgreSQL próprios desta cadeia não foram executados.
O inspetor oficial de checkouts confirmou, sem instalar ou atualizar a prévia,
App local `7544f6b` e pins HADOUKEN/Safety; doctor offline 16 OK/2 avisos/0 falhas.
O guarda central de push ainda impede publicar as branches de revisão;
não o contornar. Próximo: publicar esta cadeia após a decisão da guarda, seguir
recuperação/capacidade/pendentes E14 e aguardar a decisão específica do guarda
para PRs C/D/P00–P07/LAB.

## LAB-03 — regressão de alinhamento em revisão — 03/11/2026

Branch local `codex/lab03-horarios-alinhamento` sobre P07 local. A correção da
matriz e dos cabeçalhos já está na fonte desde `22c09f4`, refinada por
`4ac3a46`; esta revisão acrescenta um teste da matriz real de Horários que
compara as quatro colunas após rolagem horizontal/vertical e três larguras.
Três casos Tk dirigidos passaram em Xvfb no host. O defeito histórico da imagem
privada não foi reproduzido nesta fonte; DPI e monitor físico, percurso pelo
atalho com eventos elegíveis, Windows físico e PR/CI ainda exigem seus gates.
Nenhuma imagem privada foi copiada. Próximo: seguir os LAB restantes e E14
operacional após reconciliar a publicação da cadeia local.

## T13.4-P07 — consumidores de avaliações em revisão — 03/11/2026

Branch local `codex/t134-p07-consumidores-m1` sobre P06; o SHA `e538521`
abaixo identifica a composição anterior ao rebase de 03/11.
`analytics.pattern_queries` consulta os recibos P06 já gravados no ledger,
com namespace da base e corte de disponibilidade, e expõe inspeção dos fatos
de sinal/desfecho no `feature_store`. SDK, CLI `laboratory pattern-evaluations`
e `pattern-evaluation`, relatório HTML, guia Padrões do registro de estudos no
Laboratório e Dashboard usam a mesma leitura. O Dashboard apresenta os recibos
como exploratórios, ocultos por padrão, sem inventar lift, confiança ou
aprovação; ausência de resultado é explícita. A consulta não executa pesquisa
nem ordens. Ensaios sintéticos incluem CLI=SDK, HTML, reinício, corte anterior
ao registro e o mesmo símbolo em duas bases. Na composição local anterior com
entrada GUI e teste de monitor à esquerda, 58 testes dirigidos passaram, um foi
ignorado e o desenho emitiu 17 avisos de layout. `./run.sh --offline --config`
abriu a GUI em Xvfb isolado com SQLite de QA, e o menu Exibir → Registro de
estudos → Padrões mostrou o estado vazio sem fabricar avaliação. Com outro
SQLite sintético, a mesma rota exibiu o recibo persistido `reversal` em
`SYN / M1`, treino, zero eventos e estado exploratório, após reinício da base.
Os arquivos temporários de QA foram removidos. Amostra real elegível, CI/PR,
PostgreSQL e Windows físico permanecem separados.
Publicação aguarda ajuste específico do guarda central compartilhado para
branches de revisão; não contornar o hook. A prévia instalada segue em
`57d13ee`, sem estas mudanças. Artefatos privados permanecem no manifesto
existente, sem cópia. Próximo: completar gates de P07, revisar documentação
central e retomar os gaps operacionais E14 da fonte reconciliada.

## T13.4-P06 — fluxo inicial de padrões em revisão — 03/11/2026

Branch local `codex/t134-p06-fluxo-quatro-familias` sobre P05, que por sua vez
se apoia em P04. `analytics.pattern_families` compila reversão, continuação por
horário, gap e rompimento/falha na gramática tipada P02, com parâmetros
explícitos. `analytics.pattern_flow` lê somente snapshots congelados, preserva
namespace/relógio/sessão, registra acesso por papel antes de ler resultados,
avalia eventos e desfechos, chama baseline P04 e simulação P05 quando os planos
congelados permitem. Sinais e desfechos vão para definições distintas do
`feature_store`; o recibo fica no ledger de experimentos na mesma transação.
O preset em `presets.research` inclui fonte, definição, planos, resultado e
hashes de implementação, sem equivalência `.set` nem ativação. Replay com
fechamento presumido e sessão UTC sintética é marcado como tal, sem aceite
prospectivo. Ensaios sintéticos cobrem quatro famílias, duas bases de mesmo
símbolo, reinício, nenhum aprovado, veto a vazamento entre folds e rollback.
O conjunto P01–P06/datasets/experimentos teve 89 testes aprovados no Linux;
os seis testes diretos do fluxo foram repetidos após a contagem de negativos.
O teste transacional PostgreSQL do fluxo foi ignorado sem URL local; a CI da PR
deverá executá-lo. Nenhum dado real foi usado como fixture.
SDK e CLI `experiments pattern-create`, `pattern-request`, `pattern-evaluate` e
`pattern-status` expõem o fluxo no serviço existente, com modo sintético de
sessão apenas quando escolhido explicitamente para QA. P07 deve ligar os
consumidores de consulta à avaliação persistida.

## T13.4-P05 — adaptador econômico em revisão — 03/11/2026

Branch local `codex/t134-p05-simulacao-economica` sobre P04 para revisão
sequencial. `strategies.pattern_adapter` transforma eventos P02 verificados por
identidade/hash em sinais para `run_backtest`: entrada a mercado na próxima
abertura após disponibilidade, stop/alvo/prazo tipados e uma posição por ativo.
O modelo de custos exige origem, vigência, base bid, spread declarado, comissão
por lado, slippage, moeda e swap explícitos. O motor atual calcula lote, fill,
PnL, saldo e patrimônio; o adaptador relata evento sem execução e barra ambígua
com stop-first. Ordens limitadas, concorrência e moeda sem vínculo são recusadas.
O cenário dos testes é sintético/hipotético; nenhum resultado tem aprovação
econômica ou equivalência `.set`. Passaram 30 testes de adaptador, backtester e
eventos P02 no Linux. P06 deve persistir e consumir avaliações.

## T13.4-P04 — validação temporal em revisão — 03/11/2026

Branch local `codex/t134-p04-validacao-temporal` sobre P03. O plano de folds
aplica as mesmas janelas UTC a todas as fontes, recusa característica futura,
purga desfechos que cruzam o corte e embarga em tempo real. O baseline congela
estratos com metadados do treino; só compara pares de evento/controle da mesma
fonte, sessão e estrato após o corte de ajuste. Bootstrap por blocos de sessões
produz IC e uma permutação pareada explícita produz p diagnóstico sob hipótese
de intercambialidade; não implica causalidade. O contexto da campanha conta a
grade inteira, endpoints e definições extras, inclusive descartes, antes de
aplicar Bonferroni. Resolução de p insuficiente impede o status OK. P06 ainda
deve conectar snapshots, eventos e resultados persistidos. CI, dados reais,
Windows físico e qualificação final da reserva pendentes.

## T13.4-P03 — despacho por tipo de protocolo — 03/11/2026

Na branch local `codex/t134-p03-campanha-reserva`, a validação conjunta do
Laboratório encontrou uma regressão introduzida ao incluir campanhas de padrões
no guard do executor BASE: a recusa correta de um protocolo de associações
perdeu sua mensagem específica. O despacho agora conserva a orientação de
`laboratory protocol-evaluate` para associações e explica separadamente o fluxo
de campanha para padrões. Nenhum dos dois tipos chega ao executor de estratégia.
O caso falho e o novo caso de campanha passaram isolados (2/2); as suítes de
campanha e protocolo passaram juntas (13/13). Testes com fixtures sintéticas;
sem CI/PR da branch enquanto o guarda central bloquear novas referências.
Próximo: incorporar o corretivo nas branches P04–P07 e Laboratório, repetir a
seleção que falhou e publicar cada incremento quando houver destino autorizado.

## T13.4-P03 — campanha e reserva em revisão — 03/11/2026

Branch local `codex/t134-p03-campanha-reserva` sobre P02 local. O registro de
experimentos existente recebe protocolo versionado com roster de snapshots,
cortes globais UTC, endpoints, grade, critérios, semente e orçamento. Tentativas
idempotentes disputam o teto agregado sob o lock do store; recusas e descartes
ficam registradas. Acesso por papel e fonte é gravado antes de entregar uma
reserva; proposta automática posterior à exposição é recusada. Exposição
externa permanece desconhecida e a reserva não é qualificada como final.
Passaram 57 testes de campanha e regressão de experimentos no Linux; um teste
PostgreSQL foi ignorado porque a URL de teste local não está configurada.
P04 deve validar cortes e purga; P06 deve persistir avaliações/eventos. Sem
CI, PR, launcher, MT5 ou aceite real desta branch enquanto o guarda central
impedir publicação separada.

## T13.4-P02 — regras e eventos em revisão — 03/11/2026

Branch `codex/t134-p02-regras-eventos` sobre P01 local. `analytics.hypotheses`
valida AST JSON, unidade, fração decimal, lado, horizonte e hash imutável;
`analytics.pattern_engine` avalia barras fechadas por disponibilidade em lote
e prefixo, com estado reiniciável e fonte/símbolo/TF vinculados. Revisões
posteriores geram identidade própria sem reescrever eventos anteriores.
Desfechos futuros ficam separados, censurados até a recepção e sem alegar
lucro líquido; lacuna sem calendário comprovado também censura. O adaptador
`SignalSpec` aceita apenas o subconjunto de limiar de `close`, sem equivalência
MQL5/.set. Nove testes sintéticos passaram. Persistência, campanha, reserva,
simulação econômica, consumidores e aceite real pertencem às próximas fichas.
Branch local sem push/PR enquanto o guarda central impedir publicação separada.

## T13.4-P01 — catálogo e elegibilidade em revisão — 03/11/2026

Branch `codex/t134-p01-catalogo-elegibilidade`, baseada no P00 reconciliado.
`analytics.pattern_catalog` usa `data_inventory`, namespace de `datasets`,
qualidade/capacidades existentes e evidências de coleta/sessão do snapshot.
SDK e CLI `laboratory pattern-sources`, `pattern-qualify` e `pattern-freeze`
expõem a mesma seleção; captura limitada a 20.000 barras pelo store atual.
Duas bases sintéticas com o mesmo símbolo mantêm namespaces e snapshots
distintos. O leitor de Dados também aceita horário escalar em base com zona;
o snapshot dessa base continua bloqueado pelo contrato de offset fixo.
Passaram 57 testes de Dados/qualificação e 17 de relógio/P01 no Linux local.
Pesquisa, eventos,
simulação, dados reais, CI e launcher de GUI ainda não foram aceitos. O push
da branch documental e das branches de revisão aguarda resolução explícita
do guarda central compartilhado; não contornar o hook.

## E14 — auditoria pós-fill 2.13 e resgate privado — 03/11/2026

App `codex/e14-protecao-comum`, base `codex/f04-vinculo-presets`, PR279
draft, código e recibo `f36395334e431517752c5872c221aa6110228d49`
confirmados no remoto; HADOUKEN `d4d389ee0800d209bdba48ab36e392e6907949a4`/PR84
(fonte S09 2.13 `51358a16c1685cd79f4ffec0c8da464b72e10f5a`),
Safety `27b8599` detached/PR11. O manifesto fixa estas dependências para
desenvolvimento; a prévia instalada continua App `57d13ee`. O App concilia
TP em R pós-fill com a intenção e o efeito do journal; o perfil 2.13/15 exige
fingerprint e 59 inputs exatos. Os 109 testes dirigidos passaram. Compilação
MetaEditor/Wine: 0 erros, 0 avisos, 59 arquivos iguais à fonte. Backtest e
replay visual Tester do mesmo pacote sintético EURUSD/M5 14–16/10 terminaram
conciliados: oito entradas, sete ações, quatro alterações de TP pós-fill;
`reference_match=true` no replay. Prova pública em
`docs/evidencias/E14_POSTFILL_213_TESTER_REPLAY_20261103.json`.

O banco QA e os recibos privados estão na página pessoal de recuperação
existente, complemento de 50 arquivos/seis partes, ZIP SHA256
`2a8a6dff51b953a2bf8fe6f8c93904cad086d85ff0000163d004d61c96547080`.
Os anexos foram relidos da Library por hash e o verificador oficial extraiu
todos os arquivos; `qa.sqlite` passou `quick_check`. Não usar este ensaio para
autorizar DEMO ao vivo, netting, Windows físico ou perfil operacional. Próximo:
conferir o CI do SHA publicado e continuar os gates
E14 de recuperação/capacidade, pendentes, orçamento por ativo/grupo/plano,
gradientes, probabilístico e SA-01. A cadeia documental/LAB/T13.4 segue local
até a guarda central permitir a publicação da branch correspondente.

## E14 — integração de desenvolvimento do S09 2.12 — 03/11/2026

App `codex/e14-protecao-comum`, base `codex/f04-vinculo-presets`, publicou
`1310be9b80fa67d7a42f6a24661c69d2ee76529e` na PR279 draft; SHA local,
remoto e da PR conferidos. O manifesto de desenvolvimento agora fixa HADOUKEN
`8a11fcfeed9292b54432b4b5c6d5a02bcbb50807`/PR84, fonte S09 2.12
`f99ebde132c10bb078e78796e7ef048082ba07cc`,
e Safety `27b8599`/PR11. O perfil 2.11 anterior conserva fingerprint/revisão
próprios. `postfill_r_v1` é modo tipado distinto de R planejado e `fixed_r`
Python; gera InpTargetMode=3 e usa pacote vinculado somente no Tester DEMO.
O preparador oficial inspecionou os três checkouts e aceitou os pins; o modo
`--plan` passou, sem instalar nem alterar a prévia `57d13ee`. Na fonte App,
44 testes de perfil/UI e 97 de composição/execução de preset passaram;
o formulário Manual exportou/reabriu o modo com recibo sintético. HADOUKEN
2.12 passou duas checagens de fonte e compilou no MetaEditor/Wine com 0 erros,
0 avisos e 59 arquivos idênticos ao plano da fonte exata; o recibo público está
na PR84. CI App da nova ponta iniciou. Tester/replay por fonte 2.12,
percurso real do atalho, Windows físico, netting
e DEMO permanecem gates separados; nenhum perfil operacional foi liberado.
Os recibos privados anteriores seguem no manifesto e resgate independente;
nenhum novo recibo privado indispensável foi retido nesta etapa. Próximo:
ensaiar 2.12 no Tester sob posse/limites do runtime, conferir Windows CI e
seguir os itens E14 ainda abertos. A cadeia LAB/T13.4 local já incorporou esta
base em ordem, sem publicação por causa da guarda compartilhada.

## E14 — segunda correção de layout Windows em revisão — 03/11/2026

Na PR279, App `d68e125`, o rerun Windows 41668845297/attempt 2 concluiu com
4552 testes aprovados, 193 ignorados e 2 falhas (cobertura 77,74%). Retenção
do lease e os dois casos UTF-8 passaram; restaram busca/ações do catálogo e
gráfico da comparação em janela estreita. O teste de catálogo observou botão
pedido com 331 px, alocado em 294; a comparação observou canvas 672 px em
viewport de 558. O primeiro attempt desse SHA parou antes, no limite de 60 s
de um teste de lote com 6 ativos; não comprovou estas duas falhas.

Este incremento deixa ações do catálogo em linhas de largura integral quando
estreito e limita os canvases TkAgg à largura da página ao mudar DPI/tema.
Uma regressão sintética reproduziu recorte de botão no Linux antes da correção;
depois passaram 10 testes dirigidos de catálogo e comparação em Xvfb. O check
Windows do SHA sucessor, o launcher da fonte nova e Windows físico ainda são
gates próprios. HADOUKEN `2809938`, Safety `27b8599` e prévia instalada
`57d13ee` não mudaram. Próximo: publicar na mesma PR279, confirmar SHA remoto,
checks e rebater a cadeia local dependente sem perder os commits.

## LAB-10 — geometria de monitor em QA — 03/11/2026

Branch `codex/lab-series-monitor-geometry`, base local
`codex/gui-dependencias-inicializacao` (dependente da PR de GUI). A simulação de
monitor à esquerda pede `1024x800+-1024+-50`; neste host de um monitor o
gerenciador de janelas entrega `(256, 37)`. O teste passou a conferir o pedido
e o ciclo ampliar/restaurar, sem exigir posição física impossível. Antes falhou
1/1; depois passaram 29 testes de Séries, 1 ignorado e 16 avisos de layout
na fonte anterior `8b110aa`. A branch foi rebatida sobre GUI `13f6b97`;
o mesmo ajuste está em `d023c2f`, com seis testes GUI/monitor focados aprovados
na composição rebatida.
Na ponta local `8822d253`, o módulo completo de UI de Séries passou em
Linux/Xvfb: 29 aprovados, 1 ignorado e 16 avisos de layout em 127,52 s.
Sem mudança de runtime. Monitor físico negativo, atalho central e os demais
percursos LAB-01…10 mantêm os aceites próprios do roadmap; esta correção não
os fecha. Branch/PR remotos dependem da guarda central de revisão.

## Inicialização da GUI — corretivo local em revisão — 03/11/2026

Branch `codex/gui-dependencias-inicializacao`, rebatida sobre App
`0993ae7`/PR279; código da GUI em `bf38e4a` local. O recibo inicial do launcher
pertence à fonte equivalente `baa24c4`; depois do rebase, cinco testes da GUI
e um de monitor passaram na composição dependente.
O chamador agora consome `(sucesso, faltantes)`; ausência mostra os nomes e o
instalador oficial (`./install.sh` ou `install.bat`) e encerra a abertura.
O pré-voo do script ocorre antes dos imports de runtime, com o catálogo de
módulos do doctor; não instala pacotes automaticamente. 23 testes de entrada,
offline e doctor passaram no host. `./run.sh --offline --help` terminou com 0;
o parâmetro `--config` com `--offline` permite apontar uma sessão de QA para
configuração/base explícitas sem tocar a base principal. Cinco testes diretos
passaram. Pelo launcher `./run.sh --offline --config` em Xvfb próprio, a
dependência presente abriu a janela e criou apenas o SQLite de QA (`quick_check`
OK). Com `pandas` ausente por simulação no processo, o mesmo launcher mostrou
o diálogo e a ação `./install.sh`, sem criar banco ou iniciar instalação.
O percurso pelo mesmo launcher foi repetido na fonte rebatida `13f6b975`:
janela e SQLite isolado com `quick_check` OK; na simulação de `pandas`
ausente, diálogo e orientação ao instalador sem banco ou instalação.
Cinco testes diretos passaram; doctor offline 16 OK/2 avisos/0 falhas.
O diretório temporário de QA foi removido.
[Recibo público](docs/evidencias/GUI_DEPENDENCY_STARTUP_20261103.json).
Windows físico e CI de SHA publicado permanecem pendentes.
Doctor offline de desenvolvimento: 16 OK, 2 avisos (pandas-ta opcional e integração
nativa não sondada), 0 falhas.
Base privada, ponte, terminal, negociação e referências aceitas não foram usados
como fixture. Publicação desta branch depende da guarda central de PRs separadas.

## E14 — saneamento do Windows CI em revisão — 03/11/2026

PR279 segue aberta/draft na branch `codex/e14-protecao-comum`. No SHA
`a74f53977bd9e67250b072df43a17d0c3ee06a12`, Linux, PostgreSQL, instaladores
e lint passaram; Windows terminou com 5 falhas, 4549 testes aprovados e 193
ignorados. Este corretivo trata a leitura da trava pelo teste durante o lease
Windows, duas leituras de UTF-8 sem codificação explícita e dois controles Tk
mais largos que seus viewports. No host, 64 testes pertinentes passaram e o
doctor offline teve 16 OK/2 avisos/0 falhas. A suíte integral foi interrompida
com código 143 após 6%; não há aceite integral local. O CI do novo SHA tem
recibo distinto; Windows físico, MT5 e negociação não são certificados pelo CI.
Composição operacional: App na PR279, HADOUKEN `28099386`/PR84 e Safety
`27b85992` detached/PR11. O manifesto desta branch fixa esses componentes.
A prévia instalada ainda aponta para App `57d13ee`; atualizar somente após
publicação e verificação pelo launcher, preservando as sessões abertas.

## Estudo de descoberta de padrões —02/11/2026

Pedido atual: primeiro estudo/plano/roadmap para outro agente implementar.
[Roteiro T13.4-P00–P11](docs/analytics/DESCOBERTA_PADROES.md), com inventário
confirmado, contratos, método, testes, marcos e repasse executável na seção11.
P00 é somente documental; M1 exige P01–P07 e quatro famílias ponta a ponta.
Próxima ficha dessa frente: P01 (catálogo/elegibilidade), sem criar motor/store/
fila paralelos, sem ordens e sem reutilizar autorização DEMO anterior.
“Infut/5h25” aguarda definição; não bloqueia as famílias genéricas.

Base de origem Appc956305, PR279 operacional ainda aberta/draft; fonte e SHA
documental atuais ficam no registro central Projects/.workspace. Este estudo
preserva a frente operacional abaixo e os componentes existentes, sem repins
ou modificação de runtime/prévia. Não interpretar publicação do plano como
entrega de inteligência implementada ou aceite econômico.

## Execução do pilar operacional —01/11/2026

Pedido atual do proprietário inclui App, HADOUKEN e Safety, de ponta a ponta.
Matriz e sequência canônicas: [inventário, seção9](docs/propostas/INVENTARIO_F19.md#9-pilar-operacional--inspeção-da-composição-em-01112026).
Recorte inicial T20.8 corrige prechecks do executor, conexão incerta e proteção
monotônica. HADOUKEN f7e4cffc/PR76, Safety candidata1.11 833edc5/PR10; App
reconcilia pins de desenvolvimento sem alterar referências aceitas. Não
atualizar fingerprints aprovados por conveniência nem afirmar reserva agregada.
E-13/T19.57: HADOUKENdc90af73/PR77 (código86228777) corrige R/volume originais nos dois hosts,
identidade integral, recuperação de intenção e BE sem afrouxar trailing.142 testes
simulados e12 compilações0/0. Repetição final do Tester concluída pela fonte QA
imutável (53 fontes/56 vínculos do catálogo iguais por hash):13 posições/39deals/9 e4 etapas confirmadas,
44inputs e caixa reconciliados. Tick gerado deM1, sem aceite ao vivo/Windows.
Safety833edc5 não muda neste recorte. Próximo: F-04/05/10/11/12 no guardião já
existente no histórico, sem criar outro motor; seguir os demais marcos, sem Dashboard.
F04.1: H1f6dca03/PR78 (núcleoffb84c66), Safety27b8599/PR11 candidata1.12.
148testes H/checker170,16compilações0/0 e Smoke0/0. Estado individual completo/
truncado validado no Tester; S09 repetiu13posições/39deals/9+4etapas e44inputs.
App passa a tratar carteira desconhecida como indisponível e usa cálculo nativo
em moeda da conta. Reserva segue protótipo sóTesterDEMO fora da distribuição,
ainda sem journal/consumo/ligação ao executor; esse é o próximo trabalho.
Código App7c51bc4/PR272:182testes dirigidos e doctor16OK/2avisos/0falhas.
Prévia oficial com338arquivos conferidos; launcher mostra dados desconhecidos
como indefinido. Ponte de leitura atualizada com posse comprovada, sem terminal/
conta carregados; cálculo nativo de conta ainda não qualificado. QA F04 protegida
na página privada existente, sequência21:137arquivos/seis bancos restaurados e
conferidos, cinco anexos novos,304blocos anteriores preservados e quatro resumos
atualizados. Manifesto/recibo em state/qa-tmp/operational-pillar/protecao/f04.
O pilar permanece incompleto. Testes de plataforma simulada, compilação, Tester,
DEMO e Windows físico mantêm evidências separadas.

F04.2: H6c960fde/PR79 persiste reservas no módulo existente; journal Common é
autoritativo, GVs são projeção recuperável. SENDING/incerteza e IDs64bits não
somem por tempo/restart; truncamento/temporário interrompido bloqueiam envio.
149testes H/checker170, compilação0/0 e sete checks de I/O no Tester sem ordens.
Safety27b8599 continua detached/candidata1.12: esse protótipo não é distribuído.
Ainda faltam vínculo por intenção/ator/sessão/preset, consumo/reconciliação e
integração ao executor, antes de liberar orçamento agregado.

Corretivo CI da ponte: whitelist permite apenas order_calc_profit/margin entre
os nomes order_*. Testes recusam envio/check/cálculo desconhecido via RPC e pela
CLI;71casos pertinentes passaram, três CLI revalidados no código final.16OK/
2avisos/0falhas no doctor offline. O CI integral do pai5e1fe1c falhou nesses dois
testes desatualizados (4140passaram/459não executados); não inferir CI verde.

F04.3: Hd8567f26/PR80 vincula pedido final à intenção/contexto por SHA256 e
implementa conciliação da reserva por ordem/deals/posição/snapshot.151testes H,
checker170; compilação0/0 e oito checks de I/O no Tester, incluindo inicialização
durável da política. Fills/conciliação só em plataforma simulada; nenhuma ordem
nessa QA. Safety27b8599 continua inalterada/detached e não distribui o protótipo.
Próximo: conectar ao SafeExecutor e ao manifesto App, validar percurso nativo;
depois limites por ativo/grupo/plano, reduções e demais capacidades obrigatórias.

F04.4: H178ac146/PR81 liga entradas do SafeExecutor ao journal, opt-in sóTesterDEMO.
Intenção tem uma tentativa, SENDING é durável antes do envio e resposta observada
é distinta da gravação confirmada. Consumidor sem vínculo recusa política/journal
em vigor; liderança mantém arquivo Common exclusivo, sem roubo por pulso vencido.
154testes H/checker171/17compilações0/0. Tester na fontebb4760a5d7e8e4c6 confirmou
entrada/resposta/conciliação, duplicata recusada com posição aberta e encerrada,
uma saída e zero remanescentes; caixa−0,66USD reconciliado. Nove fontes iguais por
hash. Ordem histórica a mercado pode trazer preço0; o preço real continua exigido
nos deals. Hashes de vínculo são fixtures explícitas, sem atestação de preset App.
Safety27b8599 continua detached/candidata1.12 e não distribui o protótipo.
Proteção na página privada existente, sequência24:177arquivos/oito bancos de QA,
seis partes/oito anexos; todos os hashes/linhas SQLite conferidos e325blocos
anteriores preservados. Inclui dois timeouts e três diagnósticos inválidos.
Próximo: manifesto App e journal geral de gestão, depois ativo/grupo/plano,
pendentes/consumidores e capacidades restantes. Sem aceite ao vivo/restart/Windows.

F04.5: o SafeExecutor persiste intenções de close/parcial, proteção monotônica e
cancelamento no mesmo journal/contador/trava das entradas. Posse exige contexto e
ordem/deals/identificador estável; magic isolado não concede gestão. SENDING vem
antes do OrderSend existente, resposta bruta/request_id e efeito são distintos;
incerteza e parcial de broker não se repetem automaticamente. Sem pulso bloqueia
entrada e mantém redução comprovada. Envelope3 conserva entradas/tombstones.
157 testes Tools, checker 171 e Tester na fonte e7f7e708e66cd228: uma entrada,
parcial voluntária, avanço de SL preservando TP, fechamento do saldo e seis tipos
de pendência colocados/cancelados. Journal com 1084 linhas: sete entradas e nove ações
encerradas; R inicial de 10 USD/volume de 0,02 lote preservados e caixa −0,94 USD reconciliado.
Não é BE por gatilho financeiro nem fill parcial real do broker. Vínculo ainda
usa hashes de fixture; manifesto App e consumidores continuam em implementação.
Safety 27b8599 permanece detached/candidata 1.12, sem distribuir o protótipo.
O leitor App reconhece motivos dos logs novos sem equiparar volume executado a
posição zerada. SA-REF-01/runtime 33c2fa1 e sua autorização separada preservados.
Sem PLAY, restart real, netting ou Windows físico nesta frente.
HADOUKEN 7291d680/PR82; 17 consumidores compilados sem erros ou avisos.
App: 41 testes de paridade/reconciliação e 67 de SDK/API/docs/catálogo/Safety
aprovados; doctor offline com 16 OK, 2 avisos e nenhuma falha.


### F04.6 — pacote vinculado, S09 v2 e qualificação pendente

HADOUKEN ad880c13/PR83 acrescenta vínculo ao mesmo guardião/adaptador e exige
pacote no S09 v2.00. O App compara grafo de fontes, wrapper, binário e arquivo de
vínculo antes do lançamento. O MQL confere pacote/revisão, ator/estratégia,
sessão, ativo/timeframe e todos os 44 inputs públicos realmente lidos; o recibo
com contexto é gravado e relido. O hash do binário não é input autorreferente.
A serialização numérica preserva o double exato, sem depender de locale ou de
arredondamento decimal. UI, API e Budget usam o mesmo pacote/compilador/Session,
com atores declarados por fluxo, sem conceder mandato por nome.

O wrapper com 44 inputs e 17 consumidores compilaram sem erros ou avisos no core 484b38e4/fonte
45442cd0bcd0e67a.158 testes H e 128 casos App pertinentes passaram. O pacote Manual
real exportado confirmou ack nativo, mas excedeu 180s sem run final; não aprovado.
Recursos foram liberados; diário parcial/ack/fontes preservados. A manutenção
repetida do journal foi corrigida e158 testes offline passaram em 77,446s; essa
alteração ainda requer nova compilação/Tester. Nenhuma evidência anterior foi
promovida para a fonte alterada. Perfil App fica bloqueado enquanto a revisão
nativa não estiver qualificada. Reserva nativa da tarefa DEMO separada até 15hUTC;
continuar o trabalho independente, sem tomar seu runtime 33c2fa1 ou autorização.

Próximo: medir e qualificar o ciclo completo exportação→inputs→decisão→pedido→
posição→parcial/BE→saída→reconciliação; depois políticas comuns/SA-01 e demais
capacidades obrigatórias. O pilar continua em implementação. Safety 27b8599,
referências aceitas e SA-REF-01 permanecem preservadas.


Conferência isolada do material preservado: os44 inputs carregados e o ack do
contexto correspondem ao pacote real. Isso não aprova o ciclo interrompido.
App:254 testes pertinentes passaram em29,72s; doctor16OK/2avisos/0falhas.
A tarefa DEMO já agendada abaixo continua com runtime33c2fa1 e sua biblioteca
SA-REF-01 congelada, sem regeneração/repin para o corretivo. Nenhuma autorização
de negociação é transferida para a nova composição.

O código e o diagnóstico estão no GitHub. A cópia privada fica na conta ChatGPT
do proprietário, na página **MT5X Continuidade e recuperação em novo host 24 outubro 2026**.
**O host antigo e o SDCard não estarão disponíveis.** Não depender de caminhos
locais, anexos não enviados ou do histórico de uma sessão aberta no computador antigo.

Leia o [roteiro completo](docs/repasse/NOVO_HOST_20261024.md) e entregue ao agente
o [prompt de retomada](docs/repasse/PROMPT_NOVO_HOST_20261024.md).

## Encerramento por sessão e replay visual —02/11/2026

App57d13ee (PR279): `session.pause`/`resume`/`close_out` liquidam por ticket só a
exposição da sessão, sem UI; qualificado no Tester, DEMO não exercitada. Replay
pela UI segue não repetível em180s (179,3 aprovado/181,6 interrompido); perfil
S09 2.11 continua bloqueado. [Detalhes](docs/continuidade.md#encerramento-por-sessão-sem-interface-e-orçamento-do-replay-visual-02112026).

**03/11/2026:** HADOUKEN `2809938` limita os quadros do painel nativo no replay
visual (teste visual 85–99 s → 49,7 s). Jornada real dos botões 3/3 dentro de
180 s (replay 122,2/123,6/139,7 s, referência e ciclo funcional; backtest
87,0/73,7/83,5 s). Perfil S09 2.11 qualificado: fingerprint `527e696bdcc9f147`,
revisão `2809938`. [Detalhes](docs/continuidade.md#painel-nativo-com-quadro-limitado-e-perfil-s09-211-qualificado-03112026).

## Preparação operacional DEMO em01/11/2026

[Proposta e encerramento por posse](docs/sdk/demo_operacional.md#sa-ref-01--proposta-operacional-para-2-novembro-2026-aguarda-autorização):
02/11,10–12h America/Sao_Paulo, conta DEMO final9678, EURUSD M5/magic540121.
Autorização explícita recebida em01/11, limitada a02/11/2026,10–12h America/Sao_Paulo,
entradas antes de11h45 e referência runtime33c2fa1. Revalidar tudo antes do PLAY;
não pedir a mesma aprovação novamente. Mercado aberto não amplia essa autorização.
Retomada única nesta tarefa agendada para09h50 pelo Codex; máquina e app precisam
permanecer disponíveis. Autorização/recibos privados no estado da composição,
referenciados pelo registro central; nenhuma negociação iniciada ao registrar.
Auditor de sessão: `scripts/demo_session_audit.py`; `sa_ref_reconcile.py` mantém
somente o contrato histórico de outubro. A deduplicação preserva repetições por
origem. STOP não liquida: só encerrar supervisão após conferir pendências,
posições próprias e histórico, preservando terceiros. Pacote histórico e
complemento já enviados e vinculados na página privada existente, sequência15;
69 hashes/links conferidos,196 blocos anteriores preservados. Fonte/commit,
recibos e prévia atuais no registro central. SA-01 multi-TF é a próxima frente;
não retomar automaticamente o backlog Dashboard no prompt antigo abaixo.

## Ponta de continuidade em01/11/2026

Retome `codex/ponte-previa-coesa` (harmonização da ponte/launcher), sobre
DASH-05/PR267 (`codex/dashboard-volume`, aa969ea), DASH-04/PR266 (d19cd8c),
DASH-03/PR265, DASH-02/PR264, DASH-01/PR263, snapshots/PR262, planejamento DASH-00/PR261, comparação/PR260, retenção/PR259, vários ativos/PR258, Todos/PR257, ordenação/PR256, portabilidade/PR255, conexão/PR254, Expert/PR253 e persistência/PR252, inspetor/PR251, financeiro/PR250, protocolo/PR249, BD06-MACRO/PR248, MEN-PT/PR247, MEN-SOCIAL/PR246 e o corretivo
Windows da PR245. FRED/BCB seguem captura local e fases datadas retrospectivas.
Fontes sociais aguardam autorização real; português tem
versão própria e avaliação controlada, sem selo humano/representativo.
[Contratos e uso](docs/dados/PLANO_ESTRUTURA_DADOS.md#1820-painéis-sociais-explícitos--men-social). A extensão
BD16-LAB-LINKS integra fontes explícitas, atividade/indicadores/TFs ao candle
e relatório HTML local. [Uso](docs/sdk/laboratorio_series.md#fontes-vinculadas-candle-e-relatório-portátil)
e [evidência/limites](docs/dados/PLANO_ESTRUTURA_DADOS.md#1819-cruzamentos-no-candle-e-relatório--bd16-lab-links).
SHA/PR/recibos/prévia atuais ficam no registro central Projects/.workspace.
Não deduzir ciclos macro, causa do preço ou aceite financeiro das correlações.

## Referência de menções em29/10/2026

A branch de referência `codex/mencoes-aceite` contém MEN-00…08 sobre a cadeia
anterior do Laboratório/Dados. A ponta de código MEN-07 é
`72850fb7a5810932c89e87bbb691e3f2ff6dcb40` ([PR243](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/243));
o fechamento MEN-08 reconcilia aceite, proteção e documentação. A cadeia permanece
aberta, sem merge em master. [Estado técnico, uso e limites](docs/dados/PLANO_ESTRUTURA_DADOS.md#1818-aceite-integrado-proteção-e-continuidade-men-08).

Na página privada existente, a seção **Menções na internet e recuperação dos
ensaios de29 outubro2026** contém manifesto e9 partes do complemento MEN,
independente do pacote principal antigo. Restore conferiu160 arquivos por hash
e30 bases próprias de QA. Reutilize `scripts/recover_cloud_backup.py`, extraindo
em pasta nova de QA; nunca restaure os ensaios sobre a base principal. Não há
texto bruto de terceiros, credenciais ou base de negociação nesse complemento.
O manifesto/referências ficam privados, fora do Git público.

A raiz única é `MT5X`, App em `repos/app` e companions nos pins detached do
manifesto; orientações antigas de clones/worktrees são históricas. A prévia
habitual continua pelo launcher oficial `mt5x/app-development/run.sh`, com
runtime identificado e retorno preservado. Classificação tem domínio inglês
controlado; idiomas/fontes amplos, Expert, MT5/conta e aceite financeiro seguem
com gates próprios.

## Frente planejada: Dashboard Contínuo — 30/10/2026

[Plano canônico](mt5_extracao/dashboard/PROMPT_DASHBOARD.md): história visual
contínua de ativo ou robô, Flask local, evidências point-in-time e HTML offline
autossuficiente. A CLI `dashboard` abre a fotografia sem iniciar ponte ou análise.
Servidor, fotografia, arquivo, regime e volume estão implementados em seus
recortes; DASH-06…08 (hipótese, validação, vencido/invalidação) têm infraestrutura
na PR268 com integrações reais pendentes; próxima faixa é DASH-09. Surpresa real depende do produtor canônico.
As faixas restantes e os aceites integrais permanecem pendentes. Não criar motores de
cálculo/catálogo/publicação paralelos nem presumir T13.4/T13.5/T13.8 concluídas.

## Instalação inicial

No navegador, baixe o launcher desta branch `codex/novo-host-20261024`:

- Linux: [bootstrap-dev.sh](bootstrap-dev.sh). Execute no terminal:
  `bash bootstrap-dev.sh --yes --workspace "$HOME/Projects/MT5X"`.
- Windows: [bootstrap-dev.ps1](bootstrap-dev.ps1). Execute no PowerShell:
  `powershell -NoProfile -ExecutionPolicy Bypass -File .\bootstrap-dev.ps1 -Yes -Workspace "$HOME\Projects\MT5X"`.

O launcher instala Git se necessário, obtém o App, delega Python/ambiente/config
ao instalador oficial, instala a toolchain de desenvolvimento e clona HADOUKEN e
Safety nos commits do manifesto. Sem `--yes`/`-Yes`, apenas descreve o plano.
Não é preciso ter Git ou Python para baixar o arquivo pelo navegador.
Linux pode pedir a senha de administrador pelo próprio sistema para os pacotes.
Windows sem Git e sem winget precisa do App Installer/winget ou Git oficial antes
da repetição; o script informa essa ação, sem esconder a dependência.

O modo inicial prepara desenvolvimento e UI offline. Para instalar também MT5/
Wine pelo fluxo oficial, acrescente `--with-mt5` no Linux ou `-WithMT5` no Windows.
Essa etapa não concede aceite de perfil, conta, Tester, estratégia ou negociação.
Para preparar a integração Linux sem solicitar abertura de conta demo, use o
instalador oficial com `bash install.sh --yes --skip-system-packages --no-demo-account`
quando os pacotes nativos já estiverem preparados. A opção preserva instalação,
configuração e diagnóstico; conta e conexão permanecem etapas explícitas.

## O que continua pendente

O Laboratório está **incompleto, com aceite funcional reaberto** após o teste
real do proprietário. [LAB-01…10 e SA-01/02](docs/propostas/LAB_SUPER_ATR_PENDENCIAS_20261024.md)
registram todas as falhas e visões faltantes. Estado mais recente por item:
final de [continuidade](docs/continuidade.md) (LAB-08 bancada em 27/10). Prompts independentes:
[Laboratório](docs/repasse/PROMPT_LABORATORIO_GRAFICOS_20261024.md) e
[Expert Super ATR multi-TF](docs/repasse/PROMPT_EXPERT_SUPER_ATR_MTF_20261024.md).
O agente de Dados existente mantém cálculo/persistência/coluna Super ATR.
Não misturar as posses nem usar uma base antiga para substituir o motor atual.

Retomar pelo roteiro do novo host; os registros de21/10 que dependiam do SD são
históricos. Banco e WIP privado não ficam no repositório público. Autenticações
de Codex/GitHub/corretora são refeitas na conta do proprietário.

## Prompt de continuidade para o agente sucessor — harmonização de01/11

**Atribuição direta do proprietário:** o agente que recebe este prompt é o
executor responsável **nesta própria sessão**. Não é um pedido para preparar
outro repasse nem para escolher entre sessões. A frente de harmonização encerrou
sua implementação; não haverá implementação paralela dela no Dashboard.
Inicie a leitura e a execução agora, sem pedir confirmação para continuar.
Esta atribuição inclui as decisões rotineiras de implementação, testes,
integração, commits, publicação por PR e atualização da prévia já autorizadas.
Só peça ao proprietário acesso ausente, uma decisão realmente indispensável ou
uma ação fora da autorização vigente. A inspeção técnica de posse e recursos
continua obrigatória; ela não exige uma nova confirmação genérica do usuário.

Você é o único responsável por dar sequência ao desenvolvimento nesta composição.
Use somente `/home/misael/Projects/MT5X`, App em `repos/app`, com seu único `.venv`.
Leia as instruções AGENTS/RTK, este arquivo, os últimos registros de continuidade,
roadmap, plano e `mt5_extracao/dashboard/PROMPT_DASHBOARD.md` integralmente. Consulte
Projects/.workspace/projects.json para branch, SHA, PR, prévia e recibos atuais.
Não crie clone, worktree, árvore por agente, motor, cache ou estado administrativo
concorrente. HADOUKEN b730ed4a e Safety3988df13 são pins detached de leitura.

A harmonização preservou d19cd8c (DASH-04/corretivos CI), aa969ea (DASH-05/PR267)
e o corretivo separado da ponte/launcher. Não reaplique nem descarte esses commits.
O gerenciador da ponte aceita PID obsoleto somente com processo comprovadamente
ausente; PID vivo, ilegível ou porta sem posse continuam protegidos. O launcher
conserva o erro em log e o entrega à UI; o aviso de conexão é posterior ao término
do callback, sem tarefa falsa aguardando OK. Uma janela antiga não é atualizada
em memória pela troca da prévia: preserve trabalho/diálogo do usuário e oriente
reabertura pelo atalho se necessário. Não mate Wine, terminal ou processo alheio.

Menu e área de trabalho devem continuar no mesmo `mt5x/app-development/run.sh`.
Use o procedimento existente em docs/TESTAR_DESENVOLVIMENTO.md; registre SHA,
hashes, dados/ambiente compartilhados, retorno e aceite real no recibo existente.
Não confunda runtime instalado com checkout editável; nunca edite releases.
O aceite da ponte é comunicação de leitura, não autorização de conta, Tester ou
negociação. Não crie conta nem use negociação REAL para testar.

Próximo incremento: DASH-06, verificando a existência do produtor de hipóteses;
se ainda ausente, faça apresentação/estado indisponível honestos e registre
integração pendente. Depois siga DASH-07…14, inclusive modo Robô, priorização,
temas, integração Tk e medições fim a fim. Preserve clocks, namespaces e origem.
Surpresa comparável, hipóteses, Windows físico e aceite visual offline mantêm
gates próprios; nenhuma fixture ou teste de sintaxe os conclui. Não contorne
recusa de URL do Browser. CI Windows do pai d19cd8c tinha três falhas fora desta
faixa: retenção de artefatos, leitura UTF-8 de comparação e layout estreito da
comparação. Confira o SHA/check atual antes de atribuir ou corrigir uma falha.

Execute DASH-06…14 até a entrega integrada e validada no escopo permitido.
Não pare após planejamento, scaffolding, primeira faixa ou relatório de estado
se existir trabalho seguro a executar. Uma dependência analítica ausente,
check remoto em andamento ou falha comprovadamente anterior não bloqueia as
partes independentes. Conserve essas pendências e avance inclusive no modo Robô,
na integração Tk, no arquivo portátil e nos testes de desempenho. Não invente
produtores, fórmulas ou aceites para fechar um item. Acompanhe a CI nos marcos
de publicação, sem polling contínuo nem declarar concluído o que ainda não foi
verificado. Ao atingir um bloqueio real, identifique o requisito e a evidência
que faltam; continue todo o restante que não depende dele.

Uma tarefa por PR, publicação serial pelo guard, SHA remoto confirmado; sem
force push, merge automático ou release. Antes de branch/índice/commit/prévia
ou suíte pesada, confirme que não há outro agente usando o recurso. Uma árvore
limpa não comprova disponibilidade. Se voltar a haver concorrência, delimite
posse explicitamente; não substitua o pedido por outro projeto paralelo.

### E14 — proteção comum e auditoria nativa em qualificação

S09v2.11/perfil13 compõe59 inputs no mesmo adaptador/executor/journal: SL pontos/
ATR14 fechado, TP pontos/R planejado, trailing pontos/ATR por barra, BE por gatilho,
alvo virtual ATR limitado por R real, saídas por sessão/sinal e orientação.
Prioridade: risco → sessão → tempo → alvo virtual → sinal oposto → parcial/BE →
trailing/BE. Preserva TP e média ponderada/R/volume iniciais; mudanças de preset
valem na próxima sessão. ATR usa HDK_Atr/Wilder14 nas últimas250 barras fechadas.
`planned_r_v1` pré-fill é distinto do `fixed_r` Python pós-fill, ainda pendente.

O recibo histórico agora preserva preço/volume e SL/TP do deal e da ordem em
17 dígitos científicos, vinculando tickets inteiros64, posição e estado final.
R de gestão é média ponderada dos deals menos o DEAL_SL do IN original. O CSV
arredondado e o SL pedido não substituem esse dado. Perfil13 exige histórico
completo em todos os fills e recusa o formato anterior para esse aceite.
Comparações de representação da mesma cotação mantêm o limite8ulp e menos de
meio ponto; R é calculado com os bits do histórico, nunca com o stop movido.
O teste cobre os dois casos que têm o MESMO CSV/pedido: SL normalizado pelo
broker ou preservado sem arredondamento, produzindo R inicial diferente.

Auditoria final reconcilia o diário, publica hash/contexto e cruza decisões,
pedidos imutáveis, efeitos e fills. Ações sem decisão/efeito ou intenções pendentes
não aprovam resultado. Heartbeat mantém exclusão/identidade/líder sem reprojetar
reservas; toda barreira financeira continua lendo o journal completo.

Candidato2.11 fingerprint2e0a4bf209628c86,56 fontes/SHA256
b927af079a64ea02c7429e8a1f80489916e306ece02ff0628cf2d76506f8086a.
166 testes H completos em81,069s,171 fontes inalteradas/checker171. App585 testes
em130,60s/28 módulos, incluindo consumidores de eventos anteriores; doctor offline
16OK/2avisos/0falhas.17 consumidores com compilações válidas0/0 (15 observações
idênticas reaproveitadas e dois consumidores recompilados). Wrapper59 compilado0/0.
Na fonte2.11, seis backtests cada tick conciliados: ATR com7trailing/2BE, alvo
dinâmico com2closes, saída por sessão, saída por sinal, normal e invertido com
2parciais cada. Todos com diário encerrado e recursos liberados; ticks reais
não informados. Replay ATR após o corretivo Appf8cb06f coincidiu com o MESMO
pacote/banco:3posições/6deals/7trailing/2BE, diário3entradas/9ações encerradas e
recursos liberados,153,275s. As falhas anterioresRAM85%/180s foram preservadas.
O launcher compila no perfil SDK próprio antes de inicializar o Wine visual,
com prova de saída do compilador, sem reiniciar o prefixo compartilhado.
216regressões/11módulos passaram em52,91s e doctor16OK/2avisos/0falhas sem probe.
Atalho real2.11 também criou/exportou/reabriu Manualv2/59inputs em6,49s; imagens
da própria janela conferidas. Chamada direta UI/API agora admite e finaliza
seu job no mesmo Budget configurado; runner com controle existente o conserva.
Pacote/artefatos e run_id ficam ligados à tentativa; retomada preserva backtest/
replay, recusa de recursos antecede o MQL e falha no checkpoint é explícita.
167testes/14módulos em145,31s, inclusive famílias anteriores e agentes. A chamada
real do botão Backtest no atalhoef0f429 confirmou pacote/banco originais,
59inputs,3posições/7deals/1parcial/2BE/5trailing, diário3entradas/8ações encerradas,
caixa1,46USD e recursos liberados,175,747s. Replay pelo botão atingiu180s e
liberou recursos; comparação não aprovada. A primeira janela reaberta manteve
o contexto padrão01→02nov/100000 e não teve operações: não exercitada; receita
corrigida repôs12→13out/10000 pelos widgets, sem alterar o recibo anterior.
Revisão posterior ligou o retentor já existente também à admissão tardia do
Budget, protegendo perfil que falhe antes de publicar run:347regressões/22módulos
em212,93s e doctor16OK/2avisos/0falhas sem probe. Evidência anterior na tela é
limpa após falha nova; permanece consultável no banco. Regressão reproduzida e
6casos Tk/7,83s passaram após o corretivo final de apresentação. Fonte MQL não mudou.
CI App28d: Linux passou; Windows7falhas/4522passaram/193não executados. Shim MQL
long do teste corrigido para int64 explícito;29testes/5,09s no Linux, Windows pendente.

Na fonteH989534c3/2.10/ecbff494a15d51b9: managed OHLC1min backtest/replay
coincidiram em53,411s/89,347s. Manualv2 criado/exportado/reaberto no Tk do atalho
foi consumido pelo SDK no MESMO banco/pacote: cada tick/replay coincidiram em
68,091s/170,452s;3posições/7deals/1parcial/BE2/trailing5, caixa1,46USD,
diário3entradas/8ações conciliado e recursos liberados. Ticks reais não informados.
Botões de execução da UI ainda não exercitados; houve override só no processo de
QA para editar/exportar, e recusa visual do perfil bloqueado observada.

Alvo dinâmico2.10 também confirmou dois fechamentos em cada tick e replay,
caixa−0,96USD. O ensaio ATR terminou no MT5 em69,372s, mas o auditor recusou R
calculado com SL do CSV: o SL histórico mantém bits que a formatação8 perde.
A correção ce96 da comparação decimal isolada não bastava. Recibos originais,
falhas e pares anteriores são preservados por fonte; source2.11 resolve a falta
do dado histórico, com qualificação nativa própria ainda necessária.

Perfil continua bloqueado (revisão qualificadaNone). Safety27b8599 detached,
SA-REF-01/runtime33c2fa1 e referências preservados; protótipo não distribuído.
Nenhum PLAY nem autorização DEMO transferida. Página privada canônica seq35:
último delta245arquivos/dois bancos/quatro sessões restaurados da nuvem, todos
os hashes/contagens de TODAS as tabelas conferidos. Ensaios financeiros2.11
posteriores à coleta estão no próximo delta. Credenciais/contas/configurações/logs brutos não integram o
resgate. Fatos por fonte em E14_COMMON_POSITION_20261102.json. Pilar segue em
execução: TP R pós-fill, recuperação/capacidade/pendentes, SA-01, orçamento
ativo/grupo/plano, gradientes, probabilístico e aceites DEMO/netting/Windows físico.
