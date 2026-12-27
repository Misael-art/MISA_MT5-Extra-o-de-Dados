# MT5X · Diagnóstico do Ultra Preset por ativo

24 de novembro de 2026 · App de referência `0285bd4` · Engenharia, pesquisa quantitativa e experiência de uso

## Parecer

O MT5X já extrai ticks, pesquisa eventos com relógio de disponibilidade, compara regras de saída e leva perfis específicos ao Strategy Tester. O elo decisivo ainda está aberto. A composição Python aceita uma estratégia e uma posição. Para responder à sua pergunta, o sistema precisa executar **a carteira inteira em uma mesma sequência de mercado, com o mesmo caixa**, e atribuir cada decisão, custo e perda à estratégia que os gerou. Duas estratégias vencedoras em testes individuais podem pedir a mesma margem no mesmo instante. Somar seus relatórios daria crédito a operações que a conta talvez recusasse.

**A prioridade é provar um ciclo pequeno e completo.** Abertura e uma segunda estratégia registrada, um veto local, um conflito de risco global, uma mudança de gestão e uma sessão em que o sistema fica de fora. Isso testa o que torna o Ultra diferente de uma coleção de presets. Acrescentar indicadores antes dessa prova aumenta o número de combinações e o custo de descobrir se alguma vantagem sobrevive fora do período usado para procurá-la. [Composição](../../mt5_extracao/composition/schema.py) · [Backtest composto](../sdk/composed_backtest.md) · [Plano T19.52–54](PLANO_F19_PILARES_PRESETS.md)

### Alcance da avaliação

| Camada | Evidência | Alcance |
|---|---|---|
| App deste host | Código, contratos, cálculo do PF, perfis de spread, conversão de contrato, ORB, classificador do launcher e renderização | Checkout registrado em `codex/launcher-classes`. O SHA local coincide com a ponta remota dessa branch |
| Pesquisa em revisão | Recibo M1 em EURUSD, roteamento em barras, abertura qualificada no WIN, grade com risco e preset pareado | Frentes em PRs próprias. A PR388 estava aberta como rascunho. Mesmo nessa revisão a composição ainda exige uma posição |
| Executor | Leitura do Expert S09 HADOUKEN `d4d389e` e do executor Safety `27b8599` nos repositórios de origem. Conferência do recibo histórico Tester ↔ replay S09 2.13 | Evidência funcional do perfil e da revisão identificados |
| Interface | Relatório original HTML em duas larguras. Gráfico de volume relativo do Dashboard exercitado isoladamente com JS, CSS, template e ECharts originais | Dados sintéticos identificados. Capturas desta avaliação na seção 6 |
| Ambiente e dados | O bootstrap em modo plano identificou três componentes. Neste host só o App está materializado. O doctor de desenvolvimento offline com Python do sistema retornou **6 OK, 4 avisos e 6 falhas**. Faltam o ambiente do App, configuração e dependências | Ensaios puros usaram também Python 3.12 com pandas 2.2.3 existente. A base bruta privada, o percurso integral Tk, o terminal e o Windows físico ficaram fora da verificação local. A avaliação foi feita sem ordens, instalações ou suíte pesada |

[Manifesto da composição](../repasse/NOVO_HOST_MANIFESTO_20261024.json) · [Expert S09 inspecionado](https://github.com/Misael-art/projeto-indicadores-mt5/blob/d4d389ee0800d209bdba48ab36e392e6907949a4/Experts/HADOUKEN/Estrategias/HDK_S09_Referencia.mq5) · [Executor Safety inspecionado](https://github.com/Misael-art/mt5x-safety/blob/27b85992af4b10f4cd7687f370142ac88f515375/Include/MT5X/Safety/HDK_SafeExecutor.mqh) · [Pesquisa pareada em revisão](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/388)

## 1. Onde o percurso se interrompe

| O que o operador espera | O que existe | O que falta demonstrar |
|---|---|---|
| Abrir o pregão com uma estratégia própria | ORB Python. Frente WIN compara abertura nominal qualificada e primeira barra disponível | Abertura válida por contrato, praça e data, paridade de sinal e execução |
| Abrir Keltner enquanto a primeira estratégia continua | O catálogo contém Squeeze BB/Keltner, EMA/ATR e reversão BB/RSI. Squeeze é uma regra específica de compressão e rompimento | Segundo ciclo com dono, cotas e orçamento compartilhado. A entrada pretendida por Keltner precisa de definição explícita |
| Trocar entrada direta por grade durante o ciclo | Laboratório re-simula grades fixa, por ATR e direcional. F19-PESQ-11 projeta risco por nível e há trabalho nativo de ordens pendentes | Regra causal de troca, tratamento das pendentes, fills parciais e risco combinado, inclusive após reinício |
| Ajustar alvo e proteção enquanto a operação evolui | Perfis aceitam parcial, breakeven, trailing, prazos e modos de alvo. O S09 2.13 tem quatro eventos de alvo pós-fill no replay registrado | Demonstrar a nova política com concorrência, usando apenas o que o EA sabia naquele instante |
| Suspender um setup após três falhas ou ao atingir o lucro do dia | Já há janela, dias da semana, cota de ciclos e cooldown. A carteira lê risco e ordens | Definir tentativa, perda encerrada, sequência, PnL diário, reset e escopo. Suspender novas entradas do dono e manter protegidos os ciclos em aberto |
| Selecionar de zero a várias estratégias por ativo | Triagem, experimentos por fonte e pacotes para perfis específicos. Um roteador de pesquisa já devolveu conjunto vazio | Selecionar e validar o conjunto simultâneo, empacotá-lo para o EA e provar vantagem incremental e risco aceitável em dados reservados |

No ensaio local, mudar apenas `position_limit` de 1 para 2 levou à recusa explícita do contrato. O adaptador de padrões aceita entrada a mercado na abertura seguinte e posição única. A bancada de seis ativos em 21 tempos gráficos produziu 126 execuções individuais. Só um teste em que dois ciclos disputam recursos pode medir o efeito de um sobre o outro. O painel de carteira já identifica como não resolvida a contribuição individual em conta netting. [Contrato](../../mt5_extracao/composition/schema.py) · [Adaptador](../../mt5_extracao/strategies/pattern_adapter.py) · [Cotas de sessão](../../mt5_extracao/strategies/session_entry.py) · [Carteira](../../mt5_extracao/robots/portfolio.py) · [Frente de grade](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/b408f7e30a6beb9236a65588a5ca388bde8bdd66/docs/propostas/PESQUISA_SINAIS_E_OPERACIONAIS.md#f19-pesq-11)

## 2. O que os resultados financeiros permitem concluir

Conferi o SHA-256 do protocolo PF19 e recalculei, nos oito registros, o PF e o resultado líquido a partir da soma dos ganhos e do módulo da soma das perdas. Todos coincidiram com o JSON. São oito execuções sobre EURUSD, de outubro de 2025 a setembro de 2026, com duas estratégias, dois tempos gráficos e dois cenários de custo. Os cenários compartilham mercado e período. A conferência é aritmética sobre o recibo. Os livros privados e os ticks originais seriam necessários para reproduzir os fills. [Resultados](../pesquisa/PF19_RESULTADOS_20261016.json) · [Protocolo pré-registrado](../pesquisa/PF19_PROTOCOLO_20261016.json)

| Estratégia e tempo | PF base | PF adverso | DD fechado base | DD fechado adverso |
|---|---:|---:|---:|---:|
| EMA/ATR H1 | 0,6650 | 0,6094 | 18,31% | 19,93% |
| Donchian H1 | 0,7165 | 0,6601 | 34,30% | 38,55% |
| EMA/ATR M15 | 0,8366 | 0,6681 | 34,16% | 43,37% |
| Donchian M15 | 0,8758 | 0,7205 | 46,94% | 71,99% |

**Zero dos oito passou.** No melhor caso pontual, Donchian M15, o intervalo nominal de 95% do PF foi aproximadamente **0,709–1,071**. Houve 669 operações no cenário base e 671 no adverso. A mudança de custo alterou a sequência de operações. O resultado é retrospectivo, em unidades do simulador, com custos modelados e sem reserva inédita. A meta de PF 1,9 pertence a esse protocolo. [Estudo PF19](../pesquisa/PF19_RELATORIO_20261016.md)

Há duas provas mais próximas da ideia de seleção condicional. A frente M1 encontrou 768 oportunidades no treino EURUSD H1, com zero emissões de reversão e duas de falha de rompimento no recorte coberto. Seis barras da série inteira ficaram sem sessão observada única. A calibração de custo posterior ao período bloqueou a simulação econômica. No ensaio de roteamento EURUSD M15 com 6.443 barras, custos controlados e especificação de QA, o seletor terminou **sem regra elegível**. Na busca, o comparador que conhece os desfechos exibe PF 3,89. A política disponível naquele momento fez zero trades. Essa diferença ilustra o erro de costurar as melhores escolhas depois de conhecer cada resultado. [Recibo M1](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/a87dd76daccc59a0f31b6973b896d2eb3f1c51e1/docs/evidencias/T134_M1_EURUSD_H1_QA_20261106.json) · [Recibo do roteador](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/blob/b408f7e30a6beb9236a65588a5ca388bde8bdd66/docs/evidencias/T1615_RECUPERACAO_ROTEADOR_EURUSD_M15_QA_20261110.json)

O replay controlado do S09 2.13 reconciliou **oito trades**, quatro eventos de alvo pós-fill e o caixa do cenário sintético de **−3.046,92 USD**. Isso prova que um comportamento de gestão específico pode ser reproduzido e auditado. O próprio recibo mantém o aceite operacional em falso. Essa distinção deve aparecer quando o operador abrir o resultado. [Recibo nativo](../evidencias/E14_POSTFILL_213_TESTER_REPLAY_20261103.json)

## 3. Dados e coerência dos cálculos

A coleta usa `COPY_TICKS_ALL`, divide o período em blocos, repete falhas e persiste bid, ask, last, volumes, flags e chave `(time_msc, seq)`. Isso preserva eventos distintos no mesmo milissegundo. O serviço de qualidade guarda hashes por minuto e distingue origem declarada, volume de ticks, volume real, agressor e book amostrado. A cobertura integral de ticks reais permanece desconhecida quando falta referência independente. Esta é uma base adequada para acrescentar as exigências próprias de cada estratégia. [Extrator](../../mt5_extracao/tick_extractor.py) · [Elegibilidade](../../mt5_extracao/analytics/data_eligibility.py) · [Contrato do MT5](https://www.mql5.com/en/docs/python_metatrader5/mt5copyticksrange_py)

| Prioridade | Achado e consequência | Correção e prova de aceite |
|---|---|---|
| Crítica para custos | Tick sintético com bid 100, ask 99 e origem observada passou no requisito de ticks observados. Com ponto 1, produziu spread médio **−1** no calibrador. Uma origem comprovada pode transmitir uma cotação imprópria para simular um fill | Preservar o bruto e classificar a validade para execução por tipo de evento e feed. Relatar taxa por sessão. Uma cotação cruzada não pode baratear a calibração. Um negócio legítimo sem cotação simultânea continua disponível para consumidores adequados |
| Crítica para tamanho da posição | Na conversão de dados do símbolo, valor de tick, lote mínimo e passo iguais a zero viraram **1,0**. A conversão seguinte devolveu estado conhecido, com vigência histórica desconhecida. O valor monetário do tick entra no cálculo do lote | Guardar valor recebido, origem, unidade, vigência e moeda. Recusar dimensionamento financeiro quando faltar um valor indispensável. Provar lote e PnL de compra e venda por classe de ativo com referência nativa no mesmo instante |
| Alta para abertura e custo | O perfil de spread usa a hora do epoch. O consumidor usa a hora da coluna das barras. Em exemplo UTC+3 com spread 8 às 09h UTC e 1 às 12h UTC, a barra local das 12h recebeu **1**. O mesmo instante correspondia a 09h UTC | Declarar a base temporal do perfil e converter na leitura. Cobrir offset zero, não zero, virada sazonal e fronteira da sessão. Medir o efeito no feed real |
| Alta para ORB | A referência legada começa na primeira barra presente. Em nove barras M5, o dia completo não emitiu compra. Remover só a barra de 09h00 gerou compra às **09h35**. O fechamento diário do motor usa a última barra observada antes de a data mudar | Usar calendário e cobertura da faixa nominal. Registrar motivo da recusa quando faltar a abertura. Reutilizar F19-PESQ-01/04, que já compara dois pregões WIN e cobre abertura atrasada. Conferir também leilão, feriado, overnight e zeragem |
| Alta para comparar ativos | O screener usa mediana do volume real quando disponível, senão contagem de ticks. A partir de três ativos, ranqueia os valores na mesma população. Misturar escalas pode alterar quem passa no filtro | Comparar grupos de unidade e fonte compatíveis ou usar medida econômica comum, como custo para o volume pretendido. Exibir indisponibilidade quando faltar a medida |
| Alta para retomada | O log considera blocos vazios concluídos. O ordinal do tick é local à resposta de cada milissegundo. Se o provedor reentregar um grupo menor, o upsert sozinho conserva ordinais antigos. A contagem do bloco também inclui bordas regravadas | Conciliar conjunto e multiplicidade por minuto, distinguir feriado de lacuna inesperada, versionar correções e invalidar estudos dependentes. Testar resposta idêntica, reordenada e encolhida |

Os quatro primeiros achados incluem ensaios de função com entradas controladas. A prevalência e o impacto financeiro na base privada seguem sem medição. O exemplo de fuso especifica deliberadamente os dois relógios e identifica a condição de falha. [Conversão de contrato e calibração](../../mt5_extracao/strategies/specs.py) · [Consumo do spread e fim de dia](../../mt5_extracao/strategies/backtester.py) · [ORB legado](../../mt5_extracao/strategies/orb.py) · [ORB qualificado em revisão](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/376) · [Screener](../../mt5_extracao/strategies/asset_screener.py) · [Persistência](../../mt5_extracao/database_manager.py)

**Aplicação a qualquer ativo.** Identificar servidor/feed, símbolo de estudo e de execução, contrato e vigência, calendário e fuso, tick mínimo, passo de lote, moeda da conta, base de preços e custos. Para futuros, distinguir série contínua de contrato negociável e tratar vencimento/rolagem. Para ações, registrar ajustes e universo conhecido na data. Em FX/CFD, distinguir atualização de cotação de negócio com volume. O caminho P05 exige OHLC de bid. Uma série construída por negócios exige adaptador e referência de preço executável. As capacidades podem mudar de período para período dentro do mesmo ativo. [Instrumentos](../../mt5_extracao/analytics/instruments.py) · [Contrato econômico](../../mt5_extracao/strategies/pattern_adapter.py) · [Ticks reais e gerados no Tester](https://www.metatrader5.com/en/terminal/help/algotrading/tick_generation)

## 4. Como decidir se uma regra merece entrar

O score da triagem tem pesos fixos para regime, qualidade e outros fatores. O alvo probabilístico manual já estima, sob condições definidas, a primeira passagem por SL/TP existentes, com timeout e toque ambíguo. Para a régua do Ultra é preciso declarar **qual evento, em qual horizonte, sob qual ação e com qual custo**. Uma entrada que ganha 1R em 80% dos casos e perde 5R nos demais tem expectativa de **−0,2R por tentativa** antes dos custos. Uma probabilidade de acerto sozinha não escolhe entre entrar, manter, reduzir e ficar de fora. [Screener](../../mt5_extracao/strategies/asset_screener.py) · [Modelo de primeira passagem](../sdk/alvo_probabilistico.md)

1. **Congelar alternativas e risco comparável.** Registrar as oportunidades inclusive quando nenhuma ordem é enviada. Comparar, nos mesmos pregões, melhor estratégia estática escolhida no treino, carteira estática, carteira condicional e caixa. Comparar entrada direta e grade com o mesmo teto de risco do ciclo. Se a vantagem desaparecer ao igualar a exposição, o ganho vinha da alavancagem.
2. **Impedir uso do futuro.** Em múltiplos tempos gráficos, usar apenas a versão disponível na decisão. Às 09h35 uma decisão M5 pode usar a última H1 já fechada e recebida. Uma revisão posterior não muda a decisão passada. Separar aquecimento, treino, validação e reserva temporal. Excluir rótulos que atravessam fronteiras e aplicar embargo compatível com o horizonte. O projeto já tem planejador de janelas, baseline congelado e ajuste pela família de tentativas. No fluxo de padrões, ausência de relógio de recepção pode produzir a hipótese declarada de disponibilidade no fechamento. [Validação temporal](../../mt5_extracao/strategies/validation.py) · [Fluxo de padrões](../../mt5_extracao/analytics/pattern_flow.py)
3. **Testar a mudança de gestão como decisão.** No instante em que uma posição poderia trocar de alvo ou ativar a grade, comparar gestão vigente e alternativa nos mesmos ciclos elegíveis, incluindo os que perderam. Reexecutar depois a política integral, porque sair mais cedo muda as próximas entradas e a margem. Registrar número de oportunidades por contexto, dias distintos, perdas, casos ambíguos e censura. Para usar probabilidade, verificar calibração fora da amostra por faixas e regimes, com curva de confiabilidade e escore de Brier para um desfecho binário bem definido.
4. **Medir ganho marginal sob limites.** Medir expectativa líquida por oportunidade e sessão, PF por ciclo completo, DD do patrimônio marcado, pior ciclo/dia, perda de cauda, margem, exposição, concentração e correlação das perdas. Comparar o conjunto com e sem cada módulo. Reunir parciais no ciclo. Recalcular o PF por soma dos ganhos e perdas e deixá-lo indefinido sem perdas. Fixar objetivo e limites antes de abrir a reserva. Quando uma política entrega mais retorno com mais queda, há uma escolha de risco que o otimizador sozinho não resolve.
5. **Medir incerteza e qualidade de execução.** O Filtro C legado seleciona parâmetros pela soma de R e seu Monte Carlo reamostra trades individualmente. Perdas simultâneas e sequências de estresse exigem blocos dos mesmos pregões para toda a carteira. O motor calcula DD realizado e também patrimônio flutuante no fechamento da barra. Uma grade pode consumir a margem e recuperar antes desse fechamento. Para sinais dependentes do caminho, exigir ticks elegíveis ou declarar os resultados plausíveis sob as sequências admissíveis. Estressar spread, atraso, slippage, fill parcial e gaps. Registrar todas as tentativas, corrigir seleção múltipla e reservar dados futuros quando o período já foi explorado. [Métricas de patrimônio](../../mt5_extracao/strategies/equity.py) · [Experimentos](../../mt5_extracao/experiments/store.py) · [Pesquisa sobre seleção entre muitos backtests](https://scholarworks.wmich.edu/math_pubs/42/)

O resultado final deve distinguir **dados insuficientes, hipótese reprovada, capacidade do executor ausente, candidato em observação e candidato aprovado** para um escopo identificado. Um ativo com dados excelentes e nenhuma estratégia aceita é resultado completo. Um ativo com dados faltantes permanece inconclusivo. Mudanças de feed, custos, código ou contrato exigem identificar quais regras perderam sua evidência.

## 5. Desenho operacional do único Expert

Estender composição, diário, backtester, compilador, HADOUKEN e Safety existentes. A unidade do preset passa a ser um **conjunto versionado de políticas**, cada uma com condição de ativação, instante de disponibilidade, opções de entrada, gestão permitida, precedência, validade e referência à evidência. Manter estado por estratégia e estado compartilhado da conta. Cada estratégia propõe uma intenção. O controlador reserva exposição e margem, admite ou veta, e registra por quê. Um único caminho envia e reconcilia ordens. [Plano de Ultra](PLANO_F19_PILARES_PRESETS.md) · [Compilador](../../mt5_extracao/presets/compiler.py) · [Decisão de risco nativa](../sdk/decisao_risco_nativa.md)

| Evento ilustrativo do pregão | Comportamento esperado e evidência a guardar |
|---|---|
| ORB entra e segue aberto | Abrir ciclo A com dono, risco reservado, ordem, fill, custo e proteção. Cada fill parcial mantém o mesmo ciclo |
| Squeeze BB/Keltner torna-se elegível | Abrir ciclo B se houver margem e risco disponível. Se A e B pedirem o último orçamento no mesmo evento, usar prioridade congelada e guardar ambas as intenções, inclusive a vetada |
| B habilita gradiente | Trocar política uma única vez após confirmação causal. Recalcular perda da cesta ao stop, custo adverso e margem de todos os níveis. Identificar ou cancelar pendentes incompatíveis antes de admitir novas |
| A encerra e B segue. Médias e Bollinger sinalizam | Liberar somente a reserva de A. Avaliar as duas intenções novas com B ainda aberta. A regra pode admitir ambas, uma ou nenhuma |
| B atinge a terceira perda ou sua meta diária | Contar ciclos encerrados conforme regra congelada, com custos e dia da sessão. Suspender novas entradas de B e manter a gestão das posições remanescentes. Um limite global tem precedência sobre todos |
| Reinício depois de um fill parcial | Reconciliar pendentes, negócios, posição física e reservas com o diário antes de reenviar. Se o efeito de uma ordem é incerto, conservar sua reserva e identificar a divergência |

**Netting é decisão de arquitetura.** Nesse modo o MT5 admite uma posição física por símbolo. Uma venda de B pode reduzir a compra de A. Stops físicos independentes para duas parcelas tampouco cabem nessa única posição. O sistema precisa atribuir virtualmente volumes, preço, custos e PnL, definir como reduzir ou reverter e manter uma proteção física global coerente. Vetar combinações irrepresentáveis com motivo explícito. Em hedging, atribuir tickets e fills ao ciclo continua necessário. No S09 inspecionado, o handler de ticks tem uma precedência concreta de gestão e um sinal específico. O MT5 pode coalescer eventos enquanto um tick anterior está em processamento. Medir atraso, identificar o último tick processado e reconciliar transações integra a prova de paridade. [Posições no MT5](https://www.mql5.com/en/docs/trading/positionselect) · [Semântica de OnTick](https://www.mql5.com/en/docs/event_handlers/ontick) · [Fonte S09](https://github.com/Misael-art/projeto-indicadores-mt5/blob/d4d389ee0800d209bdba48ab36e392e6907949a4/Experts/HADOUKEN/Estrategias/HDK_S09_Referencia.mq5)

O teste de paridade deve localizar a **primeira divergência** entre Python e Tester na sequência de contexto disponível, sinal, regra, veto, ordem, fills, volumes restantes, proteção, caixa e patrimônio. Identificar modo de conta, modelo do Tester, cobertura, custos, revisão do EA, hashes de dados e política e inputs efetivamente carregados. Exigir replay determinístico e recuperação após reinício. A etapa seguinte é acompanhar a política congelada em dados prospectivos.

## 6. Experiência de uso, gráficos e desempenho

1. **Triagem e matriz em desktop — legíveis, com decisão fragmentada.** Na captura, o ativo está “apto” na triagem e a estratégia sugerida está “reprovada” na matriz. Os qualificadores medem coisas diferentes. O operador precisa reunir as duas seções para decidir o que pode executar. Mostrar junto ao ativo “dados aptos”, “0 estratégias qualificadas” e o motivo da última avaliação. Abrir amostra e custos a partir do veredito.

   ![Relatório original de estratégias com ativo e resultado sintéticos](../img/diagnostico_ultrapreset/01-relatorio-1280.jpg)

2. **Janela estreita — o texto se ajusta e a matriz exige rolagem lateral.** No ensaio com largura solicitada de 390 px, a área útil do documento mediu 375 px. A matriz tinha 1.242 px internos em 342 px visíveis. Manter a matriz como visão ampla e, nessa largura, oferecer lista de estratégias do ativo com veredito, PF, DD e amostra, com detalhes por expansão. O motivo hoje aparece em um atributo de título e a orientação pede passar o mouse. Disponibilizá-lo por toque e foco.

   ![Triagem na janela estreita](../img/diagnostico_ultrapreset/02-relatorio-390.jpg)

3. **Catálogo — há uma incoerência verificável.** O relatório diz “As seis estratégias” e percorre **11** entradas do registro. “Acerto típico” é metadado estático. Distinguir visualmente descrição do setup e probabilidade medida naquele ativo, com período, horizonte e amostra. Um título como “Estratégias” acompanha o registro. [Renderizador](../../mt5_extracao/strategies/report.py)

   ![Título e referências típicas do catálogo em tela estreita](../img/diagnostico_ultrapreset/03-catalogo-390.jpg)

4. **Gráfico dinâmico — há um padrão visual que funciona.** No componente RVOL, a seta esquerda mudou a leitura de 09h11 e **0,96×** para 09h10 e **1,13×**, preservando a referência de 20 sessões. A lacuna continuou visível, a mediana tinha linha e texto e o foco pelo teclado ficou destacado. O ensaio usou o componente isolado. A navegação integral de evidências do Dashboard, o Tk, o leitor de tela e o DPI físico pedem prova própria. [Componente RVOL](../../mt5_extracao/dashboard/static/js/charts/volume.js)

   ![Gráfico RVOL do projeto em ensaio de teclado com série sintética](../img/diagnostico_ultrapreset/04-volume-teclado.jpg)

**Para a bancada do Ultra**, priorizar três vistas ligadas pela mesma seleção de ativo, janela e campanha. A primeira mostra cobertura e elegibilidade de cada estratégia, com o motivo de inclusão ou recusa. A segunda sincroniza preço, faixa de sessão, ciclos simultâneos, mudanças de política, vetos e exposição em uma linha do tempo. A terceira compara capital, DD flutuante, margem e custo da política condicional e da estática nos mesmos dias. Selecionar um ponto deve abrir a regra, os dados então disponíveis e os fills. Ao reduzir pontos para a tela, preservar extremos, gaps e eventos de risco. Manter valores em texto, padrões além de cor e operação por teclado. O projeto já tem ECharts local, tokens Tk, hachura para baixa amostra e agrupamento temporal no Laboratório. [Gráficos Tk](../../mt5_extracao/ui/charts.py) · [Séries no Laboratório](../../mt5_extracao/ui/laboratory_series.py)

**O desempenho já tem gargalos medidos.** A bancada histórica de comparação terminou com **8,56 / 15,62 / 46,31 s** para consultar 21 / 63 / 126 resultados, incluindo startup. Na bancada de paginação, a primeira página SQLite de 500 itens passou de **125 ms** com 5 mil fatos para **4.738 ms** com 200 mil. O pico de alocações Python ficou perto de 1,37 MB nesse último caso. O custo inclui conferir o fingerprint da seleção inteira. Na PR308, 30 minutos de interface sintética tiveram intervalo máximo de atualização do monitor de responsividade de 0,820 s. São medições de outros contextos. A latência do EA em ticks e a deste host demandam medição própria. [Comparação e otimização](../continuidade.md) · [Benchmark de paginação](../dados/BD18A_CONSULTA.md) · [Diagnóstico PR308](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/pull/308)

**Ordem de otimização.** Mostrar primeiro o resumo persistido, carregar curvas sob demanda e verificar revisões sem refazer a mesma prova em cada página. Na ingestão, a gravação SQL em lotes de 500 ocorre depois de construir a lista de registros do bloco inteiro. A calibração de spread carrega as cotações positivas de toda a tabela em um DataFrame. Medir RSS, I/O e pico de ticks por segundo para dimensionar blocos e agregar em janelas com fronteiras determinísticas. Na UI, medir primeira resposta, primeira curva, mudança de filtro e cancelamento. No EA, medir p50/p95/p99 por decisão e atraso até o fill sob a taxa de eventos do ativo. Como objetivos iniciais de UX, validar feedback de clique em até 200 ms e resumo já materializado em até 2 s no p95 no equipamento do operador. Publicar volume, host, versão e cache frio/quente. Conferir que a otimização preserva hashes e decisões. [Leitura e gravação dos ticks](../../mt5_extracao/database_manager.py) · [Orçamento cooperativo](../../mt5_extracao/robots/budget.py)

## 7. Operação por agente

O SDK oferece catálogo, CLI JSON, fluxo JSONL, referências entre etapas, identificadores de pedido, acompanhamento de sessão e recibos. Experimentos têm diário persistente. Hoje, repetir um identificador na mesma instância do controlador pode reutilizar um recibo. A garantia geral termina quando essa instância reinicia. Além disso, confirmei que no launcher Linux deste SHA os pedidos de descoberta **commands** e **workflow methods** caem na classe que inicia a ponte, enquanto **laboratory catalog** e **experiments list** são locais. A documentação descreve a descoberta como independente do MT5. Isso pode tentar iniciar Wine para descobrir o que o agente sabe fazer. Neste host, o launcher parou antes pela falta da .venv. [Contrato do agente](../agente.md) · [Classificador](../../mt5_extracao/launch_policy.py) · [Launcher](../../run.sh)

**O agente deve poder concluir a pesquisa sem cliques.** Primeiro descobre capacidades, diagnostica o ambiente e inventaria a cobertura. Depois congela a campanha e o orçamento, executa, retoma se necessário, compara com o controle, verifica a paridade quando elegível e produz o pacote ou a recusa fundamentada. Usar os mesmos serviços da UI e os mesmos IDs persistidos. Cada etapa deve informar versão, estado, motivo, IDs e hashes dos insumos, progresso, recurso limitante e próxima ação executável. Distinguir cálculo concluído, candidato ausente, dado faltante, capacidade pendente e falha que permite repetição. Após reinício, recuperar o efeito de um pedido antes de repeti-lo. Um ativo reprovado não deve bloquear o restante do lote.

A tela inicial e a CLI deveriam responder à mesma pergunta. **Para este ativo, o que consigo estudar, o que já foi testado e o que falta para executar este preset no Tester?** Uma consulta por ativo com esses fatos evita que o agente reconstrua o estado lendo vários planos, diários e versões fixadas. Também evita reutilizar uma aprovação legada do Filtro C cuja chave é apenas símbolo, timeframe e estratégia. Para comparar revisões, custos e tentativas, usar o registro imutável de experimentos. A pesquisa, o Tester e os relatórios podem ser automatizados mantendo a autorização financeira sob controle próprio. [Registro legado](../../mt5_extracao/strategies/validation.py) · [Registro de experimentos](../../mt5_extracao/experiments/store.py)

## 8. Sequência de entrega e definição de pronto

| Ordem | Entrega e responsável natural | Aceite observável |
|---|---|---|
| 1 | Dados e instrumentos · qualificar cotações executáveis, relógio, abertura e conversão monetária | As sondas de spread cruzado, offset, propriedade ausente e primeira barra faltante têm veredito explícito. Um ativo com história insuficiente encerra com a causa correta |
| 2 | Laboratório e experimentos · reaproveitar oportunidades, ciclos e braços pareados de F19-PESQ-02/03/17. Selecionar dois ativos com microestruturas distintas e um controle inelegível | Protocolo congelado antes dos resultados. Mesmo risco nos braços. Treino, validação e reserva identificados por fonte. Repetição determinística e zero candidatos aceito |
| 3 | Composição/HADOUKEN/Safety · ampliar T19.52–54 com múltiplos ciclos por ativo, dono de cada ação e orçamento global | Uma execução da sessão ilustrada na seção 5. Perda/meta local suspende uma estratégia, veto global alcança todas, reinício após fill parcial não duplica ordem. Caixa atribuído, custos e resíduo explícito conciliam com a conta |
| 4 | Validação · comparar carteira estática e condicional, entrada direta e grade, e depois incluir mudanças de saída | Avaliar a política completa nos mesmos pregões, custos e limites, em dados reservados. Remover um módulo revela se ele acrescenta valor. O candidato inconclusivo conserva sua evidência |
| 5 | Execução nativa · compilar por capacidade, verificar inputs e histórico efetivo, reconciliar Tester/replay. Começar em um modo de conta declarado | Mesmo pacote e decisões vinculados ao mesmo ciclo. Divergência explicada desde o primeiro evento, margem e recuperação verificadas. Observação prospectiva separada por ativo e perfil |
| 6 | Produto e agente · expor cada etapa assim que existir | Uma pessoa explica na tela por que B parou e A continuou. Um agente chega à mesma resposta em JSON, de um processo novo. Cronometrar o percurso nos volumes de referência |

**Pronto por ativo** significa que o Ultra identifica as regras conhecidas a cada decisão, os módulos a que cada uma se aplica, a concorrência admitida, os limites locais e globais e o comportamento quando faltam dados. Reaberto pelo hash, reproduz o livro conjunto e aponta o primeiro desvio no MT5. O resultado econômico informa amostra, período, custos e incerteza. Isso inclui o ativo para o qual a decisão bem fundamentada é permanecer fora.

### Como reproduzir os quatro achados numéricos

Na raiz do App, com pandas e NumPy disponíveis, o trecho abaixo usa as funções do próprio checkout. O ativo QA e os preços são sintéticos. Os oito resultados financeiros podem ser reconferidos lendo a lista de tentativas do JSON PF19, dividindo o ganho bruto pelo módulo da perda bruta e subtraindo a perda bruta do ganho.

~~~python
from types import SimpleNamespace

import pandas as pd

from mt5_extracao.analytics import data_eligibility as quality
from mt5_extracao.strategies import get_strategy
from mt5_extracao.strategies.backtester import BacktestConfig, SymbolSpec, execution_spreads
from mt5_extracao.strategies.specs import spec_from_symbol_info, spread_profile, to_symbol_spec

tick = pd.DataFrame([dict(time_msc=1000, seq=0, bid=100, ask=99, last=0,
                          volume=0, volume_real=0, flags=6)])
receipt = quality.acquisition(tick, "ticks", origin="observed", symbol="QA")
report = quality.assess(None, ticks=tick, evidence=[receipt], symbol="QA")
print(quality.evaluate(report, ["observed_ticks"])["eligible"], spread_profile(tick, 1)["mean"])

info = SimpleNamespace(point=0.01, digits=2, trade_tick_size=0.01, trade_tick_value=0,
                       volume_min=0, volume_step=0)
spec = to_symbol_spec("QA", spec_from_symbol_info(info))
print(spec.known, spec.tick_value, spec.volume_min, spec.volume_step)

ticks = pd.DataFrame(dict(time_msc=[9*3600000, 12*3600000], bid=[100, 100], ask=[108, 101]))
profile = spread_profile(ticks, 1)
spec = SymbolSpec(point=1, spread_by_hour=tuple(profile["hours"]), spread_at_open=tuple(profile["open"]))
broker_bars = pd.DataFrame(dict(time=[pd.Timestamp("1970-01-01 12:00")], spread=[0]))
print(profile["open"][9], execution_spreads(broker_bars, spec, BacktestConfig())[1][0])

bars = pd.DataFrame(dict(time=pd.date_range("2026-10-01 09:00", periods=9, freq="5min"),
                         open=100., low=99., high=[110,101,101,101,101,101,101,105,105],
                         close=[100,100,100,100,100,100,100,104,104]))
for first in (0, 1):
    observed = bars.iloc[first:].reset_index(drop=True)
    signals = get_strategy("orb").gerar_sinais(observed)
    print(observed.loc[signals.entry_long, "time"].tolist())
~~~

No SHA avaliado, as saídas são aprovação do requisito de origem e spread −1, contrato marcado conhecido com os três campos iguais a 1, spread 8 na hora UTC de referência contra 1 na consulta local e, para o ORB, lista vazia contra uma compra às 09h35.
