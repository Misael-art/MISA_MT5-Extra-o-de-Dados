# MT5 Plus · Estado dos backtests e da carteira

**[Seis Gradientes no Plus](GRADIENTES_OPERACIONAIS_PLUS.md)** · Em 29/12/2026 o comparador e o backtest convencional passaram a compartilhar as seis geometrias da mesa. No lote por barras, a conferência de 19.440 casos sintéticos conciliou o livro e o saldo. A carteira de pesquisa conserva os métodos das revisões e permite comparar ciclos admitidos por estratégia e timeframe. Uma combinação válida no simulador ainda precisa de perfil nativo e validação do contrato para o Tester.

**[Comparativo multi-Expert por timeframe](BACKTEST_MULTIEXPERT.md)** · A medição histórica do EURUSD M5 soma 296 ciclos, 52 vitórias e 244 perdas. É uma referência do diagnóstico anterior. Não avalia as novas combinações personalizadas.

**Situação para uso** · A prévia permite investigar dados, reproduzir simulações locais e revisar regras. Nenhum resultado desta entrega habilita negociação. O caminho completo até uma carteira operando no terminal ainda exige homologação.

**[Seis Gradientes em DEMO](INTEGRIDADE_BACKTESTS_PLUS.md#gradientes-ultra)** · O teste conjunto de 28/12 no EURUSD M5 atingiu 24 posições simultâneas. Cada ciclo de reposição de HA HiLo chegou a abrir até cinco tickets. Donchian e os demais métodos testados chegaram a três por ciclo. A seleção é explícita na bancada técnica, sem publicação na lista de vencedores. A amostra perdeu US$ 977,09 após a comissão estimada e não habilita execução na conta.

**[Controle anterior sem grades](INTEGRIDADE_BACKTESTS_PLUS.md#desempenho-ultra)** · Em 28/12/2026 o ensaio técnico de EURUSD M5 repetiu os 46 negócios e o resultado nos dois perfis privados. A carteira econômica continua **não qualificada**. Das sete validações encontradas, nenhuma forneceu uma revisão admissível. Os nove robôs de referência e as 4.096 condições de carga foram medidos separadamente da seleção de vencedores. O ganho de US$ 251,84 após comissão estimada passou a perda de US$ 119,76 no estresse. O mesmo dia foi repetido. O tempo de processamento caiu 91,9% na soma dos dois passes. Das 288 barras de cada passe, 24 e 25 excederam 100 ms. Dos outros 207.252 ticks de cada passe, um e três excederam 10 ms. Os 5.184 registros de decisão conferem. A divergência de `0x400` foi localizada e é reversível neste recorte. A igualdade bruta segue reprovada.

**[Ciclo do UltraPreset](INTEGRIDADE_BACKTESTS_PLUS.md#ciclo-ultra)** · A partir das revisões aprovadas na reserva individual, a prévia permite montar a carteira, medir condições com substituição, salvar alternativas, registrar uma ou duas janelas futuras e conferir duas execuções do Tester. Para cada passe, a conferência exige a mesma sequência de preços, volumes, horários e custos por posição. Os grupos também precisam identificar a mesma condição de origem. A revisão substitui o critério de conferência anterior para novos estudos. Preserve pacotes antigos com o respectivo gerador.

O processo ainda requer consentimento individual para o Tester. A redução usa livros de volume fixo. A análise prospectiva confere o saldo realizado, a queda do patrimônio antes e após as decisões por tick e um cenário de custos adversos com volumes fixos. A suspensão e a requalificação alteram a classificação da pesquisa. A execução real continua desativada.

Este registro cobre a linha do [Plus #604](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/604) até a [revisão #643](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/643). Cada revisão depende da anterior. São entregas disponíveis para análise, sem integração à versão principal. Os registros de trabalho da Extração e do pilar operacional continuam em suas linhas próprias.

[Roteiro de reprodução](INTEGRIDADE_BACKTESTS_PLUS.md) · [Plano e aceite por etapa](PLANO_DE_TRABALHO.md#plus-integridade) · [Validação de instalação e Windows](validacao_instaladores.md)

## Que confiança atribuir

| Área e uso | Grau | O que sustenta a avaliação | Limite que afeta a decisão |
|---|---|---|---|
| Execução técnica no Plus local, com supervisão | **Alta** nos caminhos exercitados | Seleção, revisão, datas, fontes, execução, livro, consulta e reutilização têm verificações automatizadas. O navegador e os bancos são testados separadamente. | **Moderada** para sessões muito longas, cancelamento abrupto e Windows com terminal real. A recuperação após queda precisa de ensaio prolongado no ambiente final. |
| Indicadores e sinais técnicos em Python | **Alta** para o conjunto comparado | Os testes conferem decisões de compra e venda, níveis, prazos, desempates, reprodução e cortes da série. | A conferência de todas as condições agrupadas cobriu duas famílias. Um indicador novo e seu equivalente no Expert exigem referências independentes. |
| Pilar operacional na simulação | **Moderada** | Há regras de entrada e saída, vetos, limites de exposição, margem, prioridade, custos e livro. O plano distingue referência e variantes. | O modelo por barras não conhece a sequência completa de negócios dentro de cada barra. A referência usa mercado na abertura seguinte. Os Gradientes também aceitam limite, stop e stop-limit por barras. |
| Backtest como reprodução de regras congeladas | **Alta** para repetir casos verificados, **moderada** para estimar execução | A captura, as versões, os parâmetros, a política de risco e o resultado mantêm vínculos verificáveis. A conferência financeira pode ser repetida. | Repetir uma hipótese com exatidão mantém também seus pressupostos. Horário, contrato, custos, volume negociável e cobertura precisam ser válidos para a janela. |
| Saldo histórico sem contrato e generalização de uma estratégia | **Baixa** | Os resultados identificam quais premissas estavam disponíveis e conservam os registros antigos. | Um cadastro atual não recompõe as condições anteriores. A amostra examinada já foi usada. Não há vencedor comprovado por ela. |
| Expert e gestão conjunta em execução nativa | **Baixa** até a equivalência e **não qualificada** para operar dinheiro real | Geração de pacote, compilação, preparo, conciliação e verificações de falha já têm testes. | Os testes repetiram decisões, negócios e margem, verificaram os vetos pelo bid e ask e recuperaram uma coleta interrompida. O cancelamento durante o passe não gerou recibo. Os prazos, a igualdade estrita da fita, as falhas durante o envio e a qualificação econômica seguem em aberto. A prévia permanece sem negociação. |

Os graus orientam o uso. **Alta** indica resultado diretamente repetido no escopo descrito. **Moderada** indica evidência parcial ou hipóteses que ainda precisam de confronto independente. **Baixa** indica uma divergência observada ou falta de evidência necessária. **Não qualificada** indica ausência de aceite para aquele uso. Nenhum desses graus representa probabilidade de lucro, taxa de acerto futura ou disponibilidade contratual.

## O que está entregue e o que falta

| Situação | O que o projeto faz hoje | Próximo critério de aceite |
|---|---|---|
| **Implementado na prévia** | Datas da base por série, interseção com aquecimento e recorte personalizado. Transporte de datas entre Dados, gráfico, estudo e backtest. Robôs locais separados das extrações e dos ensaios exclusivos do MT5. Revisão e monitor com exclusões explícitas. | Usar a revisão para decidir o que realmente vai para a fila. Uma linha excluída antes do cálculo não é um erro de execução. |
| **Implementado na prévia** | Comparação da referência com até 13 variantes compatíveis. Ficha de regras, direção, veto, entrada e saída. Validação de contrato, grade mínima, lote e volume. Registro e reabertura da execução. | Verificar a fonte, o recorte e o método no livro. A seleção de todos cria comparações distintas, sem combinar saídas conflitantes numa ordem. |
| **Implementado na prévia** | Montagem documentada de tempos maiores sem substituir as tabelas de origem, conferência de procedência, rejeição de especificação genérica, cancelamento e retomada por identidade da tarefa. | Extrair resolução menor ou ticks quando a origem não os contém. Uma barra maior não revela os eventos intermediários. |
| **Parcial** | Dados, indicadores e hipóteses têm contratos de captura. Há seleção em grupo, validação cronológica, controle de múltiplas tentativas, ensaio de custos adversos e registro do preset com sua evidência. | Obter histórico contemporâneo e período ainda não consultado, congelar hipóteses e critérios antes do teste e manter uma reserva específica para a carteira. |
| **Parcial** | Ultra com catálogo de até 4.096 condições e até 32 responsáveis independentes. Agrupamento otimizado para BB/RSI e Squeeze. Expert vinculado ao arquivo e às regras que o geraram. | Qualificar cada família adicional, reduzir os atrasos, repetir com candidatos elegíveis e demonstrar que prioridade e risco se mantêm em conflitos e falhas. |
| **Precisa de revisão** | Há compilações, relatórios e carteiras históricas. A conciliação reproduz totais, mas identifica divergências por operação e por evento. As linhas de desenvolvimento do Plus e do pilar operacional têm históricos diferentes. | Explicar as diferenças, reconstruir a execução por evento, revisar as alterações em ordem, homologar em Windows com terminal e integrar somente o que passar. |
| **Ainda precisa ser implementado ou qualificado** | Faltam adaptadores equivalentes para toda a variedade pretendida de ordens e métodos. O Super ATR local carece de contraparte nativa validada. A carteira geral em tempo real segue fora do aceite. | Cobrir ordens limitadas, gatilhos de entrada e grade quando usados. Demonstrar reinício, reconexão, preenchimentos parciais, rejeição e deduplicação na carteira. Medir picos, consumo e latência em sessão prolongada. |

Um **preset** deve conservar os parâmetros e as condições sob as quais a regra foi aprovada. Um **Ultra** também precisa provar a interação das regras por ativo e período. A validação isolada de cada componente não demonstra o resultado conjunto.

## Situação do restante do Plus

Este recorte acompanha as fases do Plus. A coluna de pendências indica o que ainda separa a capacidade atual do aceite completo da fase. As funções de simulação operam em uma carteira local, separada da conta do terminal.

| Fase | Capacidade disponível | Pendência relevante para o uso profissional |
|---|---|---|
| F0 a F2 · Plataforma | API local, navegação, atividade, leitura dos estados e recibos da simulação. As 13 frentes de experiência têm registros de validação em Linux. | Verificar concorrência das fontes, isolamento de instâncias, acessibilidade e jornadas de recuperação no ambiente de destino. |
| F3 · Coleta | Inventário, extração incremental, revisão de cobertura, montagem local, histórico de ticks e acompanhamento de tarefas. | Demonstrar 8 horas com duas instâncias, reinício sem perda, retenção e restauração em ambiente separado. |
| F4 · Conta | Performance, Calendário, identificação de origens, revisão de correções e conciliação em casos controlados. | Fazer o confronto por instrumento e por modo de conta com extratos do servidor. Demonstrar custos, moedas e viradas de dia. |
| F5 · Gráfico | Estudos, navegação entre séries, indicadores e consulta das revisões de análise. | Concluir a equivalência do catálogo, conferir desenhos, profundidade, fita e sincronização de gráficos. |
| F6 e F7 · Operação | A simulação trata reservas, confirmações, cancelamentos, proteções, posições e limites por carteira. | Comprovar o executor, o Safety e a recuperação sob rejeição, entrega incerta, preenchimento parcial e disputa de ordens nos modos de conta previstos. |
| F8 · Experts | A prévia registra estados e comandos simulados. A pesquisa gera pacotes identificados. | Comprovar posse do executor, sinal de vida, reserva de risco agregado, pausa e retorno com 1, 5 e 10 implantações no terminal de ensaio. |
| F9 · Pesquisa | A seleção e a revisão de backtests, os estudos congelados, os livros e a construção de candidatos estão disponíveis no escopo acima. | Conferir a correspondência com as campanhas da linha operacional, as baterias profundas e a validação por transação e por carteira. |
| F10 · Entrega | Diagnóstico offline, versão identificada e retorno à prévia anterior. | Validar em Windows físico, resolver os critérios ainda abertos da T8.8 e obter aceite de migração. O cliente anterior segue preservado. |

A **matriz de migração** registra 551 ações distintas da interface anterior, da linha de comando e do painel. São 195 com evidência cadastrada e 356 pendentes. Entre as pendentes, 207 apontam para o Laboratório, 67 para Dados e 13 para Backtests. O inventário de Backtests reúne 28 ações. Ele inclui controles de navegação e tarefas da linha operacional. Parte dos fluxos já tem equivalente parcial. O número de linhas pendentes não equivale à quantidade de recursos inexistentes.

O verificador conferiu as 551 ações da união das duas interfaces. Nenhum teste citado por nome ficou sem referência. Em 37 das 195 ações com evidência, o verificador não extraiu um nome de teste. É necessário reler os registros dessas jornadas antes de atribuir cobertura automatizada.

Das 37 ações com evidência sem nome de teste extraído, 27 pertencem ao Laboratório, quatro a Configurações, quatro a Dados e duas a Robôs. Entre as 13 ações de Backtests ainda pendentes estão a seleção de todos os ativos e tempos deriváveis, os planos e o histórico de campanhas da linha operacional, a consulta da carteira, o cancelamento, o fechamento e a rolagem. Selecionar todos os robôs locais e comparar todos os métodos compatíveis resolve outras duas escolhas do lote. Confirme o escopo de ativos e tempos na revisão.

A revisão de um item dessa matriz precisa identificar o serviço, a rota, o caminho percorrido na tela e a evidência da jornada. A abertura de um livro de cálculos locais, por exemplo, não demonstra a importação de um plano de campanha da outra linha.

[Fases e critérios](propostas/MT5_PLUS_ESPECIFICACAO.md) · [Inventário das ações](../tests/fixtures/mt5_plus_parity.json) · [Parecer de 15 de dezembro](repasse/MT5_PLUS_PARECER_20261215.md) · [Experiência no Plus](PLANO_DE_TRABALHO.md#mt5-plus-ux)

## Referências para revisão

| Etapa | Revisões | O que conferir |
|---|---|---|
| P0 | [#605](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/605) | Dados e contratos antes de admitir uma tarefa. Datas, catálogo local, valores de posição e monitor. |
| P1 | [#606](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/606) a [#612](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/612) | Métodos, pareceres, confirmação, histórico de instrumentos, ticks e conferência de origem. |
| P2 | [#613](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/613) a [#618](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/618) | Campanha, validação de grupos, sessões, carteira e preparo do teste conjunto. |
| P3 | [#619](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/619) a [#625](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/625) | Tempos, retomada, índices de condições, decisão simultânea e verificação de trajetórias. |
| P3 | [#626](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/626) a [#631](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/631) | Datas nas telas, revisão, histórico, matriz, catálogo e premissas visíveis. |
| P3 | [#632](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/632) a [#635](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/635) | Suíte em processos sucessivos, leitura das avaliações de qualidade v1 e v2, composição histórica dos livros e paginação. |
| Registro | [#636](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/636) | Situação, critérios de confiança e limites da integração. |
| P0 | [#639](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/639) | Tratar a igualdade de preços no tick de liquidação e no reprocessamento. |
| P0 | [#640](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/640) e [#641](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/641) | Exigir o ambiente numérico no plano e manter a escolha de reuso ao retomar. |
| P0 | [#642](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/642) | Apurar resultados por posição, conferir empates e dimensionar o próximo lote sobre o saldo decimal. |
| Ultra | [#643](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/643) | Compor, reduzir, reservar janelas e conferir o Ultra por condição no Tester. |

**Linha operacional separada** · O registro [#637](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/637) preserva 51 arquivos. A revisão [#638](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/638) trata a leitura de booleanos do NumPy na admissão por família. As duas derivam de [#435](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/435) e não fazem parte da sequência acima. Os critérios de migração continuam valendo para a incorporação de cada ação.

Antes de integrar a linha operacional, reproduza as [cinco falhas em Windows](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/52167922101/job/161315919696). Verifique o teste das proteções do modo de estudo, as dimensões de tempo e a recuperação da comparação no Laboratório e a seleção e o foco no painel Tk. Confira separadamente a tarefa de Windows da revisão que pretende usar. Os controles de uma linha não cobrem as alterações da outra.

## Evidência reproduzível e limites

**[Identidade dos itens pendentes na retomada](INTEGRIDADE_BACKTESTS_PLUS.md#identidade-dos-itens-pendentes-na-retomada)** · Ao retomar uma fila interrompida, os itens concluídos e as reservas conservam seus identificadores. Os ainda não iniciados seguem a opção de reaproveitamento da revisão e exigem correspondência na série congelada. Dos seis cenários iniciais, três reproduziram o problema antes da mudança. Após o reparo, passaram os 59 testes dirigidos de fila, reserva e identidade em Linux. O diagnóstico de desenvolvimento registrou 16 verificações positivas, dois avisos e nenhuma falha. A primeira passagem ampliada foi interrompida por pressão de memória após 207 aprovações. Ela ficou fora da contagem. A descrição da revisão acompanha as verificações complementares.

**[Ambiente numérico de uma revisão](INTEGRIDADE_BACKTESTS_PLUS.md#ambiente-numérico-de-uma-revisão)** · O ambiente do Python e das bibliotecas numéricas passou a integrar a revisão e a retomada. O aplicativo bloqueia a continuação de uma fila com versões diferentes ou sem registro de ambiente. Refaça a revisão com as versões em uso. Na verificação local, passaram 297 testes de regressão, 7 de navegador e 5 de PostgreSQL isolado. O diagnóstico offline teve 16 itens em ordem, dois avisos e nenhuma falha.

**Preços de execução** · [O ensaio de fronteiras](INTEGRIDADE_BACKTESTS_PLUS.md#igualdade-de-preços-e-níveis-em-contratos-observados) demonstrou que um resíduo decimal podia permitir um stop a distância nula ou adiar uma saída em ambas as direções. Os dois motores usam o mesmo tratamento na grade declarada. Recalcule qualquer simulação anterior que possa ter sido afetada. A verificação em Linux cobriu 387 testes de regressão, 7 no navegador e 7 no PostgreSQL isolado, todos aprovados. O diagnóstico de desenvolvimento teve 16 itens em ordem, dois avisos e nenhuma falha. O confronto com o terminal continua pendente.

**[Apuração e risco composto](INTEGRIDADE_BACKTESTS_PLUS.md#resultado-por-posição-após-custos)** · A apuração por posição conserva os empates e os custos. O próximo lote em risco composto usa o saldo decimal. Recalcule os livros usados em comparações e em seleção de presets. Os 19 casos novos falharam no código anterior e passaram com a correção. Em Linux, passaram 313 testes de regressão, incluindo esses 19, mais 5 de navegador e 6 de PostgreSQL isolado. O diagnóstico offline teve 16 itens em ordem, dois avisos e nenhuma falha.

**Leitura da qualidade (#633)** · A compatibilidade entre versões foi examinada em Linux com 250 testes de regressão, 2 em PostgreSQL isolado e 11 no navegador. As referências históricas puderam ser conferidas em leitura. O diagnóstico em modo de desenvolvimento registrou 16 verificações positivas, dois avisos e nenhuma falha. Os avisos dizem respeito ao módulo opcional pandas-ta e à integração nativa fora do diagnóstico offline.

**Histórico de operações (#634)** · Verificação local em Linux com 243 testes de regressão aprovados, 3 em PostgreSQL isolado e 13 em navegador. O diagnóstico de desenvolvimento não encontrou falhas. A conferência adicional de livros anteriores às ampliações da tabela preservou as assinaturas originais. Nenhum histórico anterior foi regravado.

**Consulta paginada (#635)** · Verificação local em Linux com 398 testes de regressão aprovados, 4 em PostgreSQL isolado e 15 em navegador. O diagnóstico de desenvolvimento teve 16 verificações positivas, 2 avisos e nenhuma falha. A paginação foi testada com fontes alteradas entre consultas, bases diferentes e leitores simultâneos.

Em uma passagem por 29 páginas de históricos em cópias equivalentes, a soma dos tempos de consulta sem renderização foi de 135,71 s na revisão #634 e 15,16 s na #635. A comparação preservou o conteúdo de todas as páginas e verificou em separado o identificador novo. A primeira leitura de uma série ainda inclui a decodificação completa.

Os grupos de regressão se sobrepõem. Os resultados acima são verificações de cada revisão. Somar os grupos contaria alguns testes várias vezes.

- Em três repetições de controle com 14 simulações e 911.610 barras em SQLite, a mediana caiu de 150,06 s para 63,54 s. Foram preservados os parâmetros de controle. O valor descreve essa bancada. O tempo de um lote maior depende do número de barras, das estratégias, da reutilização e do computador.
- O agrupamento de duas famílias foi confrontado com decisões individuais em ambas as direções. A verificação de 4.096 condições artificiais em 1.500 barras exigiu 12.288.000 concordâncias. O catálogo mede capacidade de representação. O uso de condições reais exige pareceres próprios.
- No MetaEditor em Wine, 11 perfis individuais e os dois pacotes de teste do Ultra compilaram sem erros ou avisos. A maior montagem tinha nove responsáveis e 4.096 condições. A prova DEMO acima mediu o tempo por ciclo no Wine. Faltam novos ativos, regimes, modos de gestão e validação no Windows físico.
- O histórico de carteiras tem conciliação financeira interna e divergências de trajetória. A revisão da fita também detectou diferença em indicadores de eventos mesmo com cotações correspondentes. A avaliação conserva essa divergência. As amostras estudadas não servem de reserva inédita.
- O [teste Linux da revisão 630](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/52141294956/job/161230672286) alcançou o limite de memória antes do fim. A [revisão 632](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/632) isolou os grupos em processos sucessivos. As 53 verificações dirigidas e a conferência da coleta inicial de 6.015 itens pertencem àquela revisão. Consulte os resultados de CI no código exato que pretende testar.

## Como repetir os controles

1. No ambiente de desenvolvimento da raiz do App, execute `python -m mt5_extracao.bootstrap doctor --development --no-probe`. Esse diagnóstico verifica o ambiente sem acionar o terminal.
2. Execute `python scripts/pytest_ci.py`. A coleta inicial confere os módulos dos lotes e a cobertura final deve alcançar 60% no núcleo. Examine também as omissões por plataforma e dependências.
3. Para os testes de servidor, use a rotina PostgreSQL do [fluxo de CI](../.github/workflows/ci.yml) em banco de QA isolado. Confira as jornadas do navegador e a lista de validação do instalador nas duas plataformas.
4. Para conferir a migração, execute `python -m mt5_extracao.api.parity --audit --legacy-root CAMINHO_DA_EXTRACAO` com as duas revisões identificadas. O comando confere o inventário e as referências aos testes.
5. Repita o [fluxo de backtests](INTEGRIDADE_BACKTESTS_PLUS.md) em dados separados. Confira a origem, o aquecimento e os vetos antes de inspecionar o livro. Registre as diferenças por evento. Uma coincidência de saldo não basta.
6. Antes de qualquer qualificação nativa, obtenha confirmação explícita para uma sessão DEMO exclusiva. Use dados e custos vigentes, reserve material inédito e compare sinal, negócio, margem, saldo e recuperação. As verificações de código e compilação não autorizam negociar.

## Próximas decisões

Primeiro, fechar as lacunas de origem, contrato e custo. Depois, demonstrar paridade no Tester e a repetição do resultado. Em seguida, testar hipóteses previamente registradas em período reservado e examinar a carteira em reserva própria. Só revisar o aceite operacional após qualificar todos os adaptadores usados, a recuperação e a execução concorrente no ambiente final.
