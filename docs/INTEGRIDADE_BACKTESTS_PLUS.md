# MT5 Plus · integridade da pesquisa

<a id="ultra-ao-ac"></a>
## Ultra Preset · horário de entrada e AO/AC

Em **Backtests**, marque pelo menos dois robôs compatíveis. Selecione o ativo, o período e **Comparar Experts por timeframe · Gradientes**. O comparador aceita EURUSD e GBPUSD em M1, M5, M15 e H1. O passe individual do Strategy Tester usa um dia de ticks DEMO e exige confirmação. Os participantes compartilham a margem e o teto de risco. O resultado da carteira pode diferir da soma dos passes isolados.

- **Seg a sex · 09h às 17h do servidor** é a seleção inicial do formulário. A primeira execução precisa cair em dia útil da semana a partir de 09h00 e antes de 17h00. Um ciclo iniciado às 16h59 continua a receber gestão e reforços após as 17h. O calendário vem do servidor, sem conversão automática para Brasília.
- **Sem filtro de horário** mantém o controle de 24 horas. Para isolar o efeito da janela, repita a mesma fita com a mesma seleção alterando só esse campo. Cada recibo identifica seu horário. O preset assina o filtro de cada participante. As requisições legadas sem janela preservam a regra original. O lote Python geral e as carteiras já qualificadas mantêm o contrato anterior.
- **Comissão se ausente** conserva a média de US$ 3,25 por lote por lado. Para EURUSD, o cenário [Raw de US$ 3](https://www.fpmarkets.com/pt-br/mt4-5-fees-charges/) usa a tarifa publicada em USD. O cenário só desconta a estimativa se a posição inteira não apresentar comissão nem taxa no Tester. Não se presume que a conta do participante tenha essas condições. Estresse acrescenta um ponto adverso por lado.
- **AO/AC · Inclinações · candidato** aparece em EURUSD M1. Acrescente, por exemplo, Donchian. Selecione entrada única, dinâmico ou ambos. A inclinação do AO cruza zero. A do AC deve cruzar zero no mesmo sentido entre uma e cinco velas fechadas depois, uma confirmação por virada. Uma lacuna reinicia a leitura. A primeira oportunidade é a abertura seguinte.
- O stop inicial fica a duas vezes o ATR de 14 barras do fechamento de confirmação. O prazo termina no primeiro tick a partir de 900 segundos do primeiro negócio. A inversão não encerra a posição. Sem alvo ou parcial. O stop tem precedência e a segurança da carteira permanece ativa. Fim de fita ou interrupção antecipada exige revisão.
- A entrada única usa uma posição. O dinâmico prevê dois reforços contra o movimento, pesos iguais e distância de 0,25 ATR da vela de sinal por nível. O teto é 0,05% do saldo por variante no comparador, considerando todas as pernas. Desvios, saltos e limitações de execução podem ampliar perdas.

### Comparação isolada por ticks

O módulo `laboratory.ultra_ao_replay` usa uma fita cronológica com campos `time_msc`, `bid` e `ask`. Restringe-se a EURUSD de cinco casas, 100 mil EUR por lote, mínimo e passo de 0,01 e conta em dólares. O pregão é intradiário e requer cobertura após a última saída. Verifique fuso, mudanças de calendário, lacunas, limites, contrato e origem antes de calcular. Reserve uma amostra inédita e registre previamente período, critérios, hashes dos dados, custos e versão.

```python
from mt5_extracao.laboratory import ultra_ao_replay as ao

stream = ao.quotes(ticks)
events = ao.opportunities(stream, inicio_ms, fim_exclusivo_ms)
costs = ao.Costs(per_side_cents=comissao_por_lote_em_centavos,
                 adverse_points=desvio_por_lado, risk_cents=risco_por_ciclo)
single = ao.replay(stream, events, costs, dynamic=False)
ladder = ao.replay(stream, events, costs, dynamic=True)
```

Os dois livros usam os mesmos sinais e orçamento fixo. Não entram em outro ciclo durante a barra do encerramento. Compras entram no ask e liquidam no bid, vendas fazem o inverso. O spread já está no preço. Comissão linear por lado é arredondada por negócio. A queda máxima inclui posições abertas a preço de liquidação. Margem, rejeições, latência, impostos e custos de remessa ficam fora. Contrato diferente, tarifa mínima, faixa de volume, financiamento ou moeda diferente exigem outro modelo verificado. Uma tabela comercial e ticks de referência não demonstram os custos pessoais. Para conferir operações realizadas, concilie os negócios de entrada e de saída, volumes, comissão, taxa e swap com o extrato da entidade e do servidor corretos. Retire dados de identificação antes de compartilhar.

Para reproduzir os cenários sintéticos rode `tests/test_plus_ultra_ao_ac.py` e `tests/test_plus_ultra_comparison_browser.py`. A aprovação econômica, a paridade com o Tester e a ativação seguem independentes. O candidato fica fora do catálogo de campeões.

A prévia executa simulações locais. A validação de uma regra e a habilitação de negociação têm processos separados. A conferência nativa requer um passe isolado e confirmado no Strategy Tester DEMO. Nenhuma ação deste fluxo envia ordens a uma conta ou libera negociação.

[Estado da pesquisa, confiabilidade e evidências pendentes](ESTADO_MT5_PLUS_BACKTESTS.md)

## Preparar os dados

1. Em **Dados**, marque as séries. Confira a cobertura da fonte no relógio da série e os avisos de qualidade. O controle de histórico da conta, no topo, tem outra finalidade.
2. Em **Contratos e custos**, solicite **Atualizar contratos do MT5** com o terminal da mesma origem conectado. O Plus consulta a especificação, calcula referências de ganho, perda e margem nas duas direções e confere a identidade da sessão antes e depois da leitura. A tela informa o horário e a moeda. A atualização é local e explícita. As referências documentam o momento da consulta. Para um estudo histórico, registre a vigência pelo histórico de instrumentos.
3. Se houver ticks confiáveis, pode-se calibrar o spread. A medição percorre os ticks em blocos, conserva a primeira cotação de cada hora e o tempo de validade até a cotação seguinte, limitado a 60 segundos. O custo na simulação pode superar o mínimo da barra. Verifique a correspondência dos relógios de barras e ticks antes de interpretar a curva.
4. Para suprir séries faltantes, **Preparar extração** leva ao formulário. **Derivar** só aparece com uma fonte mais fina e compatível. A montagem da tela exige blocos completos alinhados, mantém a origem e recusa sobrescrever uma série de outra procedência. Não transforma M5 em M1.
5. A cobertura integral preenche os campos de datas. Em lote, os extremos mostrados resumem o conjunto. **Base completa por série** respeita a primeira e a última barra de cada fonte. **Período comum** usa a interseção, reserva aquecimento e mostra a partir de quando pode haver operações. **Personalizado** usa dias inteiros e inclui o dia final. Gráficos e estudos preservam seus limites explícitos de barras.

A [referência de ticks](https://www.mql5.com/en/docs/python_metatrader5/mt5copyticksrange_py) e a [de barras](https://www.mql5.com/en/docs/python_metatrader5/mt5copyratesrange_py) descrevem o tempo UTC do transporte. Não atribuir por conveniência um fuso a uma base antiga. As referências de [resultado](https://www.mql5.com/en/docs/trading/ordercalcprofit) e [margem](https://www.mql5.com/en/docs/trading/ordercalcmargin) descrevem cálculos nas condições observadas. Uma extrapolação de margem para outro instante ou volume tem limites, em especial com conversão cambial ou alavancagem escalonada.

## Revisar o lote antes do cálculo

O catálogo local contém estratégias Python executáveis. O Tester tem identificação separada. Ao selecionar os robôs, confira **Revisar lote**. Para cada combinação, a tela identifica fonte, alvo, parâmetros, custos, amostra e restrições. Em Super ATR, o tempo maior é o alvo e M1 é a fonte. Para VWAP, o modo automático exige as duas evidências de volume. Os modos de ticks e real podem ser ensaiados separadamente.

A decisão compartilhada está em `robots/eligibility.py`. Sem contrato utilizável o pedido é excluído antes de formar a fila. Com evidência incompleta, só se admite uso exploratório. **Exigir evidência financeira completa** também exclui esses casos. A falta de histórico, de custos ou de sessão comprovada exige resolver a origem ou limitar o uso do resultado. Uma classificação financeira documentada ainda requer verificação estatística, conciliação e revisão humana.

A assinatura da revisão considera o conteúdo das barras, qualidade, configuração, contrato, relógio, custos, código e seleção. Alterações antes de confirmar ou durante a captura invalidam a revisão. A retomada usa a fotografia gravada e a identidade do método. Histórico na mesma combinação de ativo e tempo, sozinho, não habilita reuso.

O monitor conta os trabalhos admitidos. As exclusões continuam no resumo. Falha técnica, interrupção, ausência de operações e reuso têm significados distintos. Ao reabrir a tela, confira o identificador do lote e os totais. O carregamento do resumo dispensa a leitura de todas as curvas pela interface.

## Regressões reproduzíveis

- `tests/test_backtest_contract.py` cobre stop do lado de liquidação, passo, distâncias mínimas, custos, margens, insolvência por gap, calibração e troca de sessão durante a observação.
- `tests/test_plus_batch_review.py` usa duas fontes artificiais por ativo e reproduz a contabilidade de 72 e 168 pedidos. Guarda motivos simultâneos e separa os totais pela primeira restrição. Verifica alteração de preços com os mesmos extremos, filtros de data e estado parcial após reinício.
- `tests/test_plus_backtest_browser.py` usa um navegador com perfil descartável e uma base temporária. Confere datas, seleção integral de robôs, exigência financeira, revisão, confirmação e reabertura.
- Repetir no ambiente gerenciado com `.venv/bin/python -m pytest -q` e os caminhos acima. Para os testes de navegador, indique o executável já instalado em `MT5_PLUS_TEST_BROWSER`. A suíte cria e encerra a própria sessão.

### Igualdade de preços e níveis em contratos observados

A soma de uma cotação com o spread pode cair no número de ponto flutuante imediatamente anterior ou posterior ao preço decimal do stop. A diferença já bastava para aceitar uma distância nula ou adiar um toque no nível. O backtest e a reavaliação de saídas do Laboratório agora usam a mesma conversão nas cotações de abertura, máxima, mínima e fechamento, do lado de liquidação da posição.

O motor calcula o tick mais próximo pela fração decimal do contrato. Só corrige a representação se a diferença estiver dentro de quatro espaçamentos do número de ponto flutuante, com teto de 1/16 do tick. A vizinhança depende da escala do preço. Não se aplica o teto como tolerância fixa. As frações genuínas do spread continuam nos preços calculados. As séries de origem e as entradas usadas para produzir os sinais ficam intactas.

Para conferir, execute `python -m pytest -q tests/test_backtest_quote_grid.py tests/test_backtest_contract.py tests/test_trade_resim.py` no ambiente do repositório. Os testes geram barras nos limites de compra e venda, preços a um tick de distância, spread fracionário, viradas de dia, lacunas antes de uma ordem temporal e empate entre stop e alvo. Com uma distância mínima declarada igual a zero, o stop inicial ainda precisa estar estritamente no lado correto. Um toque exato conta como toque.

Recalcule simulações anteriores afetadas. A identidade do motor mudou e os identificadores antigos seguem disponíveis para consulta. Para uma comparação auditável, fixe a série, o contrato, a janela e as premissas. Confira a igualdade das assinaturas dos sinais e reconstrua o preço de liquidação em ticks inteiros quando as cotações e o spread estiverem nessa grade. Registre diferenças por operação, inclusive as que reduzem o saldo. A soma de um livro pode estar correta mesmo quando um toque foi registrado tarde demais.

A verificação em Linux cobriu 387 testes de regressão, 7 no navegador e 7 no PostgreSQL isolado, todos aprovados. O diagnóstico de desenvolvimento teve 16 itens em ordem, dois avisos e nenhuma falha. O confronto com o terminal continua pendente.

## Comparar métodos sem misturar condições

Em **Backtests**, selecione uma estratégia e escolha **Comparar métodos no lote**. O lote recebe símbolo, tempo, período e parâmetros do formulário revisado. Também é possível começar por **Dados** ou encaminhar uma seleção de **Campanhas** para um novo lote. O plano de campanha anterior permanece intacto.

- **Somente a referência** usa as regras do robô. **Testar todos os métodos compatíveis** pede as 13 hipóteses adicionais declaradas em `robots/operational.py`. Cada comparação parte da referência. As duas opções explícitas de volume do VWAP dão origem a duas referências se forem pedidas juntas. A revisão identifica alternativas incompatíveis e elimina as equivalentes ao controle. Confira as contagens antes de confirmar.
- O limite da tela é de 200 combinações de origem em Backtests e de 4.096 referências e variantes após expansão. O orçamento do serviço ainda pode interromper a fila antes disso. Divida por ativos ou por método. A retomada usa também a identidade da variante. Métodos, dados e parâmetros fazem parte da assinatura.
- **Alvo** em risco inicial ou pontos, **stop** inicial em pontos quando o robô permite, **sessão** por dias e janela de entrada, **espera** após saída, **tempo** absoluto, eficiência, retorno ao canal ou volatilidade. São modos de pesquisa. Os preços de compra e venda respeitam os lados da cotação. A ordem de entrada local é sempre a mercado na abertura seguinte ao sinal. Uma ordem limitada, um stop de entrada ou uma grade de ordens exige outro adaptador e comprovação específica.
- A janela de entrada usa o relógio da série. O padrão de comparação vai das 9h inclusive às 17h exclusive, de segunda a sexta. Ajuste os minutos e dias ao instrumento. A janela nunca cria feriados ou uma sessão de bolsa certificada. A ausência de barras na janela é motivo de exclusão. Os prazos representam **tempo corrido**, calculado sobre a duração nominal da barra. A variante por ATR usa 250 barras de semente antes do primeiro preenchimento e reavalia no fechamento.
- O ORB admite **parcial em R** com ajuste para a entrada após preenchimento e **trailing em degraus** pelo fechamento. Uma parcial precisa anteceder o alvo total e deixar volume negociável. A faixa de abertura é a do dia observado. A grade deve dividir exatamente a faixa e os níveis aparecem só depois de completar a janela. Uma mudança de dia sem barra no fechamento nominal não permite antecipar a saída. A próxima abertura liquida a posição e o resultado informa o atraso. Um sinal pendente expira na mudança de dia.
- O Pullback conserva a parcial da estratégia original enquanto o adaptador alternativo não for qualificado. O Super ATR preserva o lote fixo e não tem stop de preço. O controle inverte por cruzamento de níveis completos. A variante **persistente** exige manter o novo lado até o fechamento maior, sem lacuna nem empate. Em **imediato só na saída**, o cruzamento contrário encerra a posição e o novo lado espera confirmação. Os três cenários usam M1 e as mesmas seis relações entre tempos.
- **Ver livro** em um resultado salvo consulta o livro de operações, vetos e curva sob demanda. A ficha é a que acompanhou aquela execução. O detalhe separa sinais de entrada, tentativas e operações. Um sinal durante uma posição ocupada ou na última barra pode não gerar tentativa. Preços do livro e horários de barras são do modelo OHLC. O recibo compara os sinais e níveis, vetos, preenchimentos, operações completas, saldo e patrimônio flutuante. O livro de período anterior pode ter somente uma amostra ou não conter um recibo.

A tela de revisão mostra a ficha efetiva ao clicar no nome do método. Os valores sugeridos são parâmetros explícitos de exemplo para comparar comportamentos. Não foram otimizados pelo lucro. Qualquer mudança depois da revisão exige nova verificação. Uma combinação com **zero operações** não equivale a uma falha do motor nem comprova a estratégia.

### Provas dos métodos

Executar `tests/test_plus_operational.py`, `tests/test_orb_exits.py`, `tests/test_plus_method_causality.py` e `tests/test_plus_backtest_browser.py`. O conjunto inclui alteração de revisão, troca de regras por método, recorte da bateria, comparação com a fórmula ATR, lacunas no fechamento e truncamento dos seis pares do Super ATR nos três modos. Os preços artificiais, o navegador isolado e as regras de pesquisa não qualificam paridade com fills de uma corretora.

## Verificar o ensaio gravado

1. No resultado individual de estratégia, use **Registrar no livro**. O orçamento retoma a mesma referência em caso de repetição. O motor confere a identidade do código, a série congelada, parâmetros, assinatura de sinais, operações, vetos e curvas antes da publicação. O lote e o teste de um robô Python já registram o ensaio.
2. Em **Ver livro**, abra **Reprodução e robustez por ensaio**. Em uma execução recente, **Verificar reprodução e robustez** refaz o cálculo pelas definições congeladas. Uma alteração no código ou ambiente impede a conferência com a versão nova. Testar de novo gera outra referência. Registros anteriores sem recibo também precisam de novo ensaio.
3. Confira a estatística no mesmo livro. A reprodução confere as linhas do livro de operações, o diário de observações, as curvas e as métricas. O cenário adverso multiplica a comissão e o deslizamento por 1,5 e acrescenta um tick de deslizamento por execução a mercado. O spread segue a mesma fonte. A regra de dimensionamento pode mudar o volume. Custos ausentes continuam uma limitação.

A matriz mostra a execução mais recente de cada combinação. Um parecer histórico do Filtro C não autoriza o resultado de outra janela. Os pareceres ficam em `_strategy_verdicts` com identificador por conteúdo. O índice `_strategy_validation` continua servindo à triagem. A primeira atualização de uma chave salva também o parecer anterior que ainda estava disponível. Não há como recuperar por esse mecanismo pareceres já sobrescritos antes da atualização. O Filtro C usa janelas cronológicas, recalibração e o Monte Carlo das operações. O Super ATR usa M1, lote fixo, o par selecionado e sensibilidade aos outros modos de confirmação. É um diagnóstico separado da seleção congelada.

### Convenção de pesquisa e limites

O dia é o dia civil observado no relógio da série, inclusive com zero entradas. O retorno usa o patrimônio flutuante do último fechamento observado do dia contra o anterior. O primeiro dia parte do capital inicial. Um cruzamento de meia-noite não define necessariamente a sessão de uma bolsa. Não se criam observações em dias ausentes.

O ensaio usa [reamostragem de blocos móveis](https://stat.ethz.ch/R-manual/R-devel/library/boot/html/tsboot.html) de cinco dias consecutivos, sem circularidade, com reposição e corte do último bloco ao tamanho da série. São 2.000 replicações por padrão, semente 42. A queda p95 compõe os retornos diários e mede a perda desde o maior patrimônio, incluindo o inicial. A queda flutuante de toda a série é verificada em separado. O risco entre os preços observados requer validação por ticks.

O intervalo percentil bilateral de 95% da média diária é individual. O teste unilateral usa a distribuição centrada das médias reamostradas e a correção de uma observação na contagem da cauda. O valor p ajustado usa [Bonferroni](https://stat.ethz.ch/R-manual/R-devel/library/stats/html/p.adjust.html) para a família declarada. A resolução mínima é a razão entre o tamanho da família e o número de sorteios mais um, limitada a um. Quando a resolução não basta, o critério não passa. A contagem retrospectiva considera como piso o maior entre as tentativas do lote e as execuções locais sobrepostas no mesmo ativo e tempo. Isso não recupera escolhas externas ou apagadas. Uma janela já vista continua **diagnóstica**, qualquer que seja seu resultado.

O protocolo padrão exige 30 dias observados, 10 dias com entradas, 20 operações por direção, resultado líquido positivo, patrimônio positivo, limite de queda e contagem total e fator de lucro conforme a configuração da estratégia. Os limites padrão são 20%, 100 operações e fator finito acima de 1,3. Também se exige intervalo acima de zero, significância corrigida até 5% e ausência de saída diária atrasada. Os dois cenários precisam satisfazer os critérios. Esses valores são escolhas de protocolo para teste, sem inferência de lucratividade ou aprovação para negociar.

### Separar confirmação e reserva antes do primeiro resultado

1. Em Backtests, abra o lote e marque **Separar confirmação e reserva antes da procura**. Escolha um ativo, um tempo de decisão e uma fonte. A janela de procura aceita vários métodos compatíveis e inclui a referência de cada um. O formulário sugere 60%, 20% e 20% dos dias corridos. Ajuste os limites da procura, confirmação e reserva, o intervalo de embargo entre elas e o total de hipóteses, inclusive as descartadas fora do aplicativo. A divisão é [cronológica](https://scikit-learn.org/stable/modules/generated/sklearn.model_selection.TimeSeriesSplit.html), sem treinamento com o futuro. As três etapas são simuladas com posições inicialmente zeradas e o próprio aquecimento.
2. Confirme o ineditismo apenas se de fato desconhece as duas janelas. A revisão verifica metadados, qualidade e impressões digitais. Bloqueia reuso identificado em capturas anteriores, ensaios, triagens e protocolos locais do ativo, inclusive em outros tempos. Essa verificação não cobre visualizações ou estudos fora dos registros. A gravação da referência e dos papéis precede os cálculos da procura. Aumentar ou diminuir a janela depois exige outro plano, preservando o histórico de exposição.
3. Confira o custo e as exclusões. O protocolo usa como piso o total de tentativas locais sobrepostas na procura, mais a grade e os métodos incompatíveis. Ajusta a quantidade de sorteios com limite de 100 mil e recusa famílias que não consegue distinguir. Compare apenas itens com as mesmas oportunidades. Exige o lote concluído e uma única seleção explícita. Na execução escolhida, abra o livro e **Congelar seleção**. As outras alternativas ficam descartadas. A decisão é irrevogável.
4. Após cumprir os critérios nas duas condições de custo da procura, abra a confirmação. Somente após a confirmação satisfazer os mesmos critérios, abra a reserva. O acesso fica registrado antes da avaliação, inclusive quando ela for interrompida. A reprodução da procura e a simulação de cada janela com e sem estresse usam até seis cálculos por etapa contando a referência. A diferença pareada dos retornos diários é informativa. O protocolo avalia a hipótese pelos limites absolutos fixados antes da seleção, sem alegar que uma variante superou a referência.
5. Confira os vereditos por etapa no mesmo livro. Um resultado sem registro íntegro da escolha, dos acessos e do manifesto da etapa não é promovido. O ensaio histórico continua disponível como diagnóstico. A aprovação estatística deixa pendentes paridade, carteira e validação de execução e nunca libera negociação.

Repetição local com banco temporário e provedor artificial, uma suíte por vez

```sh
.venv/bin/python -m pytest -q tests/test_plus_frozen_validation.py tests/test_plus_forward.py
.venv/bin/python -m pytest -q tests/test_validation.py tests/test_robots_matrix.py tests/test_experiments.py
```

## P1 · Da execução congelada à conferência nativa

1. Em **Backtests**, opcionalmente declare no lote a moeda, a comissão por lote e por lado e o slippage em pontos. Use ativos com as mesmas premissas. Os custos manuais representam hipóteses. O Tester aplica as condições efetivas e a comparação expõe o resultado delas. Uma redução de risco vale só para a simulação selecionada. O limite é o menor entre o valor configurado e 0,5% por operação. Uma estratégia de lote fixo mantém sua regra.
2. Abra o livro e escolha **Preset de pesquisa e paridade no Tester**. Gere a revisão, exporte o JSON e reimporte o mesmo arquivo. A reprodução verifica o manifesto, a identidade do ensaio, os parâmetros, o método, o livro com preenchimentos, as curvas, os custos e a cadeia de revisões. Só um ensaio local reproduzível serve de origem. O JSON não confere permissão de uso.
3. Confira a correspondência, os parâmetros efetivos, a referência financeira nativa para os dois lados e o horário. Corrija qualquer divergência de contrato antes de simular. A simulação exploratória com referência disponível pode servir para diagnóstico. Continua bloqueada para qualificação. Quando a base começa ou termina no meio de um dia, uma janela nativa mais ampla pode divergir mesmo com datas iguais.
4. Na instância DEMO autorizada, confirme o teste exclusivo. Confira o passe, execute o replay visual do mesmo pacote e selecione **Comparar por negócio**. O servidor verifica o perfil, a sessão, os arquivos da compilação, os inputs efetivos, o orçamento e a liberação de recursos. Guarde o relatório e o extrato com a sessão. Baixe o JSON da comparação. A falta de um desses passos impede concluir a evidência.
5. **Salvar Manual verificado** só aparece depois do parecer compatível. A aplicação confere novamente as evidências e protege o arquivo de destino. A revisão nomeada não modifica a seleção ativa. Um resultado favorável de pesquisa permite avaliar a composição em carteira. Nenhuma etapa autoriza usar o pacote em conta.

### Correspondência e precisão

- O mapeamento verifica o Expert, os includes, a versão e os tipos. As opções dependem do método. A biblioteca com a revisão de conciliação de volume tem perfis para S09, Pullback Nativo, HA/HiLo, Madrid, Estocástico, VWAP, EMA+ATR, Donchian, Bollinger+RSI, ORB e Squeeze. Isso não prova a paridade de nenhuma operação. O Pullback exige a parcial de metade em 1R e a proteção após confirmação. O Super ATR em cruzamento não pode usar o parecer de um Super ATR triplo. Variantes sem mapeamento, janelas com aquecimento externo e perfis diferentes ficam identificados para pesquisa local.
- Em **Laboratório › Compor**, a seleção inicial traz o primeiro e o último dia da série e o depósito da configuração de pesquisa. Alterar uma data deixa o período personalizado. **Usar contexto gravado** recupera uma janela já declarada. **Exportar sem novo contexto** conserva o fluxo de rascunho. O livro e o arquivo do candidato continuam vinculados ao recorte original.
- O [intervalo do Tester](https://www.metatrader5.com/en/terminal/help/algotrading/testing) começa no dia inicial e termina **antes** do dia final. O último dia do formulário é incluído adicionando um dia ao fim informado ao MT5. O relógio é o do servidor. A [configuração de partida](https://www.metatrader5.com/en/terminal/help/start_advanced/start) fixa depósito, moeda, alavancagem, modelo e agente local. O relatório precisa confirmar ticks reais integrais em ambos os passes.
- Um observador do [OnTester](https://www.mql5.com/en/docs/event_handlers/ontester) grava por sessão um [extrato](https://www.mql5.com/en/docs/files/fileopen) das [barras](https://www.mql5.com/en/docs/series/copyrates) e dos negócios via [HistorySelect](https://www.mql5.com/en/docs/trading/historyselect). A revisão inclui OHLC na precisão declarada, horário, spread e ambos os volumes. A comparação com a base indica a primeira barra divergente. [Negócios](https://www.mql5.com/en/docs/constants/tradingconstants/dealproperties) são conciliados por posição, ordem, identificador e tempo em milissegundos. Ordem sem confirmação completa não é preenchimento.
- Cada preenchimento modelado na abertura exige o [primeiro tick](https://www.mql5.com/en/docs/series/copyticks) da [barra confirmada](https://www.mql5.com/en/docs/series/ibarshift), no mesmo milissegundo. O recibo conserva separadamente o início da barra e o horário real do negócio. A falta do tick ou dois ticks de abertura no mesmo milissegundo impedem a prova. Uma execução intrabar deve ocorrer no intervalo observado, incluindo o início e excluindo o fim. Respeitam-se as fases da trajetória. O preço admite meio tick, o volume admite 0,000000001 lote e a moeda admite 0,005 por medida. A referência foi fixada antes da comparação. O horário do fechamento de uma barra não comprova o percurso dos ticks dentro dela.
- Os cinco perfis de entrada compartilhada identificam propostas inclusive sem tentativa, e a sequência de decisões que usam pelo menos 300 barras, até 1.500. A observação usa o percurso instrumentado do motor. Toda divergência em sinal, veto, proteção, preenchimento, saída, comissão, taxa, swap ou caixa mantém o bloqueio. Uma série igual em barras ainda pode gerar percursos diferentes em ticks. Comprovar o teste e o replay continua necessário.
- Para admissão em carteira, exigir ainda protocolo cronológico com a reserva de uso único, sem pendências financeiras. Os vereditos se referem à versão que produziu o resultado. Reproduzir depois de uma mudança de código pode exigir nova pesquisa com outra reserva.

### Verificação isolada

Usar uma base de QA e o provedor falso. Rodar `tests/test_plus_candidates.py`, `tests/test_plus_shared_native.py`, `tests/test_plus_tester_history.py`, `tests/test_parity_reconcile.py`, `tests/test_preset_execution.py`, `tests/test_native_inputs.py` e `tests/test_plus_backtest_browser.py`. Conferir alteração de fonte, arquivo, parâmetro, custos, contrato, dados, proprietário, sessão, soma e primeiro negócio. Os testes sintéticos incluem estados positivos para isolar a persistência. O aceite nativo requer o terminal e a série originais.

O perfil observado tem até 900 segundos para [compilar o grafo instrumentado no MetaEditor](https://www.metatrader5.com/en/metaeditor/help/beginning/integration_ide). Continua sujeito ao orçamento e ao cancelamento. A mudança cobre o prazo padrão dos ensaios com conferência das condições do Tester. Mantém limites menores explicitamente solicitados. Uma expiração continua como pendência técnica, sem novo passe automático nem reclassificação de ensaios anteriores.

### Medições desta revisão

- Em Linux com prefixo Wine e tela de QA exclusivos, recompilamos no MetaEditor os 11 perfis instrumentados com o conjunto de referências compatível com `b7158d2`. Todos geraram binário, sem erro nem aviso. Uma compilação de referência por perfil teve mediana de 33,50 s e intervalo de 32,64 a 45,58 s. Abertura de ambiente e sincronização ficam fora desse cronômetro. A prova cobre as entradas e o artefato de compilação. O passe e a conciliação dos negócios continuam independentes.
- A leitura incremental da evidência foi comparada com `3ceaeb62dfb6` em 480 decisões sintéticas de VWAP, com 1.500 barras de cinco minutos por janela e uma barra nova por evento. Duas repetições de cada lado em processos separados produziram recibos idênticos. A mediana de tempo passou de 18,56 a 17,53 s. O maior RSS foi 126.724 KiB antes e 121.456 KiB depois. Essa comparação mede somente a verificação do diário. Não determina a latência de um Expert.

## Vigência documentada de contrato

Em **Dados** ou **Backtests**, marque um ativo e abra **Contratos e custos dos ativos selecionados › Vigência documentada do contrato**. A base precisa identificar o servidor. Consultar o histórico e conferir um arquivo não grava o contrato. A leitura automática do MT5 continua limitada à observação de hoje.

1. Baixe o modelo em branco da seleção. Complete com a especificação histórica e o boletim do servidor da época. Use um rótulo sem dados pessoais e JSON UTF-8 de até 64 KiB. Conserve o documento original e a fonte independente.
2. Use instantes ISO com fuso explícito. `valid_from` é inclusivo, `valid_to` é exclusivo. `known_at` indica quando a informação passou a estar disponível. `observed_at` e o último instante da calibração não podem ser posteriores ao conhecimento. O relógio das barras e o deslocamento da base devem ser os corretos.
3. Preserve valores na unidade original do servidor. Preço e variação de referência em unidades de cotação, volume em lotes, lucro, perda em módulo e margem em moeda da conta. Informe as duas direções separadamente. O teste monetário reconcilia variação e valor por tick. A margem de referência precisa vir do documento. A apresentação do boletim pelo usuário não autentica a origem desses valores.
4. Informe a medição por ticks de todos os 24 horários do servidor, em pontos. `hours` usa o spread médio e `open` o da abertura. Registre período, número de dias e ticks. Mantenha comissão, slippage e moeda também nas premissas do ensaio. Sem comprovação ou com método de cálculo fora da cobertura, trate o resultado como exploratório.
5. Confira a prévia, SHA-256, origem e vigência. Só a confirmação acrescenta uma revisão a `_instrument_facts`. Alterar o arquivo ou o histórico exige nova prévia. O mesmo documento é idempotente. Para corrigir, preserve o início e informe o novo instante de conhecimento. Nenhuma leitura sobrescreve o cache atual nem recalcula um ensaio antigo.
6. Revise o lote novamente. A seleção segue o histórico conhecido em cada barra. Revisão tardia, série com vigência parcial ou especificações diferentes no mesmo ensaio não recebem comprovação financeira uniforme. Separe janelas de contrato homogêneo antes de reservar dados inéditos.

### Relógio no ensaio

Quando o servidor gravou as barras no próprio relógio e o fuso da base está vazio, a ficha do lote e a bateria de Dados oferecem **Declarar o fuso da pesquisa neste lote**. Informe servidor menos UTC em horas, em passos de 15 minutos, e o identificador do documento. Atestar somente se o valor valer para todas as séries, dias, etapas e embargos. Se o servidor mudou de horário, separe os períodos. Um deslocamento atual não serve de prova para o passado.

A revisão identifica o fuso efetivo e o lote conserva a declaração. Só essa leitura de pesquisa no mesmo banco fica com o offset informado. O livro mostra o valor da execução. A declaração não converte as cotações originais nem ajusta a conta, a SIM ou o arquivo de configuração. Bases UTC ou com zona sazonal não admitem essa substituição. Use lote com um único robô para personalizar premissas do individual.

### Verificação

Use `tests/test_plus_contract_history.py`, `tests/test_plus_contract_history_browser.py`, `tests/test_backtest_contract.py` e `tests/test_plus_forward.py`. Os boletins artificiais desses testes servem apenas à bancada isolada.

### Extrato anterior de custos fixos

O modelo opcional com extrato acrescenta `execution_profile.charges`. Identifique o documento por
`report_sha256`, sem enviá-lo ao servidor. Informe comissão por lote e por lado na moeda do boletim e
deslizamento fixo em pontos, ambos não negativos. Para as entradas e saídas de uma compra e uma venda
anteriores à observação financeira, forneça o número de linha, a data ISO com fuso, o lote, a cotação
executável (ask ao comprar, bid ao vender), o preço realizado, a comissão com o sinal do extrato e a taxa.

A prova é uma declaração local. A conferência não autentica o emissor nem demonstra que quatro negócios
representam a distribuição dos custos. O modelo confere ordem, datas, lote, precisão, sentido do deslizamento
e custo em cada negócio. Tarifa adicional, lotes fracionados fora da grade, comissão variável, parcial ou
divergência com os valores do lote exigem outro modelo ou mantêm o estudo exploratório. Só a presença
dessa conferência, em um contrato de vigência histórica aplicável, permite considerar um zero declarado.
O cenário adverso ainda acrescenta ao menos um tick de deslizamento. A conferência precisa ser repetida
pelos negócios efetivamente registrados nos dois passes do Tester.

### Margem dos dois lados

Em `execution_profile.margin_rates`, declare a moeda base em `base`. Para modelo linear, informe
`fixed` verdadeiro e os multiplicadores do documento em `buy` e `sell`. Por exemplo, 115% usa 1,15
(`1.15` no JSON). Em [Forex direto](https://www.mql5.com/en/docs/constants/environment_state/marketinfoconstants)
a verificação usa tamanho do contrato, volume, alavancagem quando aplicável, preço da referência e a
[taxa de cada lado](https://www.metatrader5.com/en/terminal/help/trading_advanced/margin_forex).
A tolerância é um centésimo da moeda. A vigência exige moeda de margem igual à base do par e lucro
na moeda de depósito para validar esse método. Os demais modos conservam a referência como estimativa.

Para taxas flutuantes indique `fixed` falso e os dois multiplicadores nulos. Uma única referência por lado
não permite inferir faixas de volume, descontos de hedge, carteira ou conversão cruzada. Taxas variáveis ou
ausentes deixam o estudo exploratório. As margens do Tester e o recibo da carteira precisam de conferência própria.

## Histórico de ticks

Em **Dados**, selecione um ativo e, no modo de extração do MT5, escolha **Histórico de ticks do MT5**.
Também há um atalho nos contratos. O intervalo preenchido acompanha o ativo e o timeframe das barras,
com indicação se a referência usar outros tempos. O timeframe orienta as datas. A fita é uma por ativo.
Confira o relógio, o servidor, o espaço e o período antes de confirmar. Faça primeiro um intervalo pequeno.
Sem barras com origem declarada, colete uma série do mesmo servidor antes dos ticks.

A fila de barras e ticks é a mesma. Há cancelamento e uma leitura de cada vez.
O Plus usa [copy_ticks_range](https://www.mql5.com/en/docs/python_metatrader5/mt5copyticksrange_py)
com todos os tipos de mudança e transporte de segundos em UTC. Os campos de data usam o relógio
bruto da série. A janela termina no menor entre a meia-noite após o fim pedido e o minuto posterior
ao último M1 fechado confirmado pelo terminal. O limite é exclusivo. Cada hora mantém todos os ticks
no mesmo milissegundo em ordem. As horas sem dados são consultadas novamente na retomada.
A condição de símbolo nativo comprova a declaração do terminal. Cobertura integral continua desconhecida.
A fita preserva os valores originais de `time_msc` e o recibo registra `mt5_raw_clock`, provedor e servidor.
Comprove o deslocamento antes de cruzá-la com uma fonte UTC externa. A ordem não é reconstruída pela hora de exibição.

O modo protegido da prévia lê cada bloco de volta e compara os minutos e a sequência antes de confirmar
a gravação das cotações e da prova na mesma transação. Um conflito, uma troca de conta ou uma resposta
malformada interrompe a leitura. Blocos anteriores persistem. Repita a mesma seleção para retomar.
Correções do provedor exigem outra revisão de dados. Tabelas antigas do PostgreSQL com ponto flutuante
de precisão simples podem recusar a conferência. Não há conversão destrutiva de históricos anteriores.

## Comparar modos nas mesmas entradas

Em **Backtests**, a tabela **Onde testar cada método de compra, venda e gestão** identifica o que cada motor executa e explica as restrições. Para explorar as saídas, abra **Ver livro** e **Comparar modos nas mesmas entradas**. O painel tem comandos para marcar todos os modos compatíveis, limpar e comparar. Cada linha descreve um cenário separado e mostra os parâmetros do registro. A mesma análise aparece em **Performance** e em `mt5x trades compare`. O botão fica disponível depois da conferência do livro. A simulação independe de uma sessão do terminal.

- O ponto fixo reproduz o controle. Para um backtest Python gravado, o serviço exige contrato, barras preservadas, identidade do motor, parâmetros, perfil de custos e reprodução integral de cada posição e curva do backtest. Em seguida compara quantidade, direção, preços, horário, motivo, lote e líquido da re-simulação de controle. Tolerâncias absolutas de preço de 1e−10, lote de 1e−9 e meio centésimo por operação, no total e em cada ponto das curvas de saldo e patrimônio. Um desvio interrompe a comparação antes de exibir alternativas. O serviço lê os parâmetros e os custos do ensaio, inclusive quando as preferências mudam.
- O preço de abertura inclui o spread da primeira cotação na saída de uma venda. O modelo conserva as restrições de alteração do stop, a relação entre parcial e alvo, a virada do dia e a abertura após uma lacuna. O gradiente usa o lado de entrada da cotação e desconsidera adições além do stop ou alvo do ciclo nas execuções vinculadas. O cenário com posições adicionais não admite parcial ou prazo simultâneo. Movimentação por nível do sinal, stop em degraus, mudança de relógio e saída sem stop exigem o backtest da estratégia completa.
- Os resultados são condicionais às entradas já observadas. Alterar uma saída pode liberar outras oportunidades ou prolongar uma posição além da entrada seguinte. O quadro exibe quantidade e resultado por direção, pico por posição e níveis vetados. Saídas alternativas, gradientes e dimensionamento sequencial não comprovam disponibilidade de margem, paridade de execução ou funcionamento conjunto. Os modos de sequência só aparecem habilitados para um robô com suporte expresso. Nenhuma comparação gravada no livro converte esses resultados em preset.

Ao comparar outros livros, leia a contagem de entradas usadas, excluídas e com horário aproximado. Preço, volume ou stop ausentes não geram uma operação válida. A conferência é reproduzível com `tests/test_plus_execution_modes.py`, o teste em `tests/test_plus_execution_modes_pg.py`, a jornada `tests/test_plus_execution_modes_browser.py`, os cenários de re-simulação, prazo e dimensionamento e a paridade API/CLI do livro. Os parâmetros são exemplos de estudo. A ficha do robô e a revisão do lote informam as regras realmente usadas.

### Conferência das barras montadas

Em **Dados → Montar**, selecione a origem mais fina disponível, o ativo, o destino e os dias. O Plus só inclui blocos completos, alinhados no relógio da base. Use essa função para ampliar a cobertura de estudo. A montagem não recupera o caminho dos preços dentro da barra, a agenda da bolsa nem um spread executável. Usa o menor spread, os extremos, a primeira abertura, o último fechamento e as somas dos dois volumes. Uma barra M5 não permite reconstruir M1 ou M3. Sem os minutos correspondentes, o Super ATR também permanece fora da fila.

Na revisão do lote exploratório, use **Montar séries ausentes da base local** para criar vários destinos em sequência. A seleção contém um item por ativo e período ausente, independentemente do número de robôs. Remova os que não deseja criar e confirme. Em Personalizado, a montagem usa os dias escolhidos. Para ampliá-la, marque a origem completa. Nos demais modos usa toda a origem antes de recalcular a interseção, se pedida. Alterar um destino ou a extensão desmarca a autorização. Parar preserva as séries já criadas. Uma série que surgiu depois da revisão será preservada. A montagem não envia um lote para a fila. A nova revisão exibe a cobertura e exige confirmação própria para o teste. Para editar os dias sem alterar o pedido do lote, use Dados.

Preços, recebimentos e registro de origem de cada destino são publicados na mesma transação. Os destinos de outra origem são preservados. Uma interrupção pode deixar a tabela vazia, sem linhas ou marcador. Nesse caso é possível repetir a montagem. O histórico de versões do bruto mantém os conteúdos distintos. Não apagar dados para tentar eliminar um alerta.

Antes de aceitar uma montagem offline no lote, a revisão recalcula as barras usando a mesma conexão de leitura do inventário de preços. Verifica também montagens intermediárias. Uma alteração em uma abertura que não muda a vela final já muda o resumo SHA-256 da origem e exige nova revisão. O livro conserva os identificadores da montagem original. São evidências da entrada lida, sem atestado de procedência do fornecedor.

Ao encontrar uma divergência, siga **Conferir** para localizar o primeiro horário e **Remontar** para abrir o par de períodos sem iniciar gravação. Se a origem estiver ausente ou incompleta, primeiro obtenha as barras que faltam. Para uma cadeia M1 → M5 → M15, repare M5 antes de M15. Um legado com uma barra parcial não é apagado por uma montagem de blocos completos. É possível usar uma janela que exclua aquela barra. A verificação detecta também blocos que se completaram em lacunas internas depois de uma correção. A extensão antes da primeira e depois da última barra alvo e as interrupções de sessão exigem inspeção própria. O modo de derivação por calendário do Laboratório tem registros próprios e permanece separado.

A triagem geral da base na tela e a saída JSON da linha de comando exibem o mesmo escopo. Tanto o bloqueio por pré-requisitos (`blocked`) como a avaliação cronológica com recalibração (`walk_forward_screen`) mantêm `activation_authorized=false`. Consulte o livro da execução para a avaliação da configuração fixa.

## P2 · Conferência de campanha e carteira histórica

No **Laboratório**, em **Validar e comparar → Campanhas**, abra **Histórico nativo · Matrizes e carteiras do Tester**. Selecione a matriz e use os filtros para conferir os planos em lotes de 50. Diferencie cálculo próprio, reuso comprovado, resultado incompatível, ausência de cálculo, interrupção e tentativa sem conclusão conhecida. A identificação combina lote e chave do trabalho. Duas estratégias podem ter o mesmo rótulo de configuração.

Em cada linha, expanda o motivo para ver a ação de conferência. **Baixar pendências da matriz** reúne os casos sem resultado comprovado em todas as páginas, inclusive os que ainda não começaram. O arquivo identifica o lote, a chave do trabalho, os horários e a ação indicada. O arquivo é uma lista para conferência e não uma fila executável. Nenhum perfil de terminal é aberto ou alterado.

O serviço consulta a assinatura da matriz, o plano, o registro de propriedade e o resultado que cada combinação aponta. O identificador de boot no Linux só comprova o fim de um proprietário de outro boot quando a máquina, o escopo e a cronologia permitem. Dúvida mantém a posse protegida. A consulta não inicia nenhuma sessão, fecha processos ou reescreve o diário. Depois de corrigir a causa de uma falha, revise dados, pacote e orçamento antes de retomar pelo executor original.

Em **Passes de carteira**, abra **Conciliar** ou **Ver conclusão**. Confira o identificador do plano, do preset, do binário e da fita. A leitura usa os arquivos preservados da execução, os livros vinculados e o relatório da plataforma. Um arquivo de replay avulso permite visualizar sua própria série. O vínculo de custos e posições precisa dos artefatos originais.

- O estudo é refeito na ordem registrada, com os volumes observados no teste de cada participante. A regra de exposição histórica tem de reproduzir quantidade, vitórias e saldo registrado. Sem seleção inequívoca, a atribuição detalhada permanece bloqueada.
- As entradas coincidem por participante, sentido e segundo no relógio do servidor. A comparação separa as ausentes, os efeitos brutos de quantidade e resultado unitário, comissão, taxas e swap. Valor por unidade inclui a mudança de saída e o arredondamento aos centavos. Ausência de recibo de custo impede atribuir a diferença a um encargo específico.
- O diário precisa concordar com os eventos, contagens, pedidos, entradas e preenchimentos do relatório. A recusa no mesmo segundo é evidência temporal. Não implica que aceitar a entrada produziria o resultado do ensaio isolado. Exposição concorrente altera decisões posteriores.
- Compare também sobreposição, pico de posições, margem, menor folga, eventos dos ticks e os limites do contrato. O líquido reconciliado e o aceite técnico legado não servem como autorização econômica nem operacional.

Reprodução em base sintética isolada, sem abrir o terminal

```sh
.venv/bin/python -m pytest -q tests/test_plus_archive.py tests/test_process_owner_boot.py tests/test_batch_budget.py
```

A prova condicional `tests/test_plus_archive_pg.py` usa apenas o schema de QA descartável do PostgreSQL. Para o fluxo na tela, execute `tests/test_plus_archive_browser.py` com o navegador de testes. Os dois verificam dados sintéticos e não exigem uma conta.

A conciliação separa preços, horário, volume, ordem e marcas de evento. Quando o recibo contém as máscaras de divergência, o total precisa coincidir com a quantidade de registros afetados. Consulte os campos da [estrutura MqlTick](https://www.mql5.com/en/docs/constants/structures/mqltick) e a distinção entre modos de [CopyTicks](https://www.mql5.com/en/docs/series/copyticks). Campos repetidos podem acompanhar uma alteração em outro campo. Um bit sem semântica documentada continua registrado e impede afirmar que as duas fitas são iguais.

## P2 · Grade de hipóteses e seleção em grupo

1. Marque as estratégias em **Backtests**. Abra **Comparar parâmetros de entrada e saída das estratégias**. Use os valores registrados pelos robôs ou indique outros valores para um eixo já cadastrado. O valor de controle vem da configuração efetiva da estratégia. Um ensaio muda um parâmetro ou um método operacional por vez. A seleção dos dois tipos de comparação não gera o produto cartesiano. As restrições da estratégia, do instrumento e do tempo de decisão permanecem válidas.
2. Antes da procura, separe a confirmação e a reserva. Valores incompatíveis, repetidos ou fora da faixa precisam de revisão. O número de combinações deve respeitar a capacidade da pesquisa e o orçamento de trabalhos. O piso de hipóteses inclui controles e tentativas observadas. Informe também os testes externos da mesma família.
3. Concluído o lote de procura, abra **Ver livro**. Uma alternativa é manter só o ensaio aberto. Para estudar um grupo, escolha **Marcar toda a grade** ou selecione manualmente as demais hipóteses. A navegação mostra até 50 linhas de cada vez. Mudar a seleção desmarca a declaração. O ensaio aberto faz parte do grupo. O servidor descarta os itens fora da escolha e preserva a precedência registrada no plano.
4. Confirme a escolha uma vez. O protocolo verifica a origem, o método, o controle e o custo de cada ensaio. Os testes de cada etapa adotam as mesmas janelas e a mesma correção para a família inteira. O grupo tem acesso único por etapa. Cada parecer tem o seu identificador e remete à escolha inicial, ao manifesto e à avaliação anterior.
5. Abra o livro de uma hipótese que continua elegível para confirmar o grupo. Revise depois a lista antes de abrir a reserva. Uma hipótese que perdeu os critérios não volta à etapa seguinte. O acesso é registrado antes do cálculo. Se houver interrupção após abrir a janela, um resultado parcial não qualifica um participante. Uma nova pesquisa precisa de dados ainda inéditos.
6. Para seguir até a carteira, as três etapas precisam ter sido concluídas por pelo menos dois participantes compatíveis. Cumprir esses critérios deixa pendentes a reprodução dos presets, o Tester, o replay e a medição conjunta.

**Custo da avaliação.** O orçamento considera até quatro cálculos por alternativa na seleção e seis na confirmação ou reserva, incluindo a reprodução da origem e da referência. Ao marcar o grupo, confira o máximo por etapa. O serviço recusa antes de congelar se a próxima etapa puder exigir mais do que o teto registrado. O critério de Bonferroni usa a família original mesmo quando há poucos sobreviventes. Com muitos candidatos, o total de sorteios aumenta para permitir resolução suficiente. O serviço recusa uma família que ultrapasse a resolução disponível. A aprovação por hipótese não constitui uma segunda reserva para avaliar a carteira.

Na bancada descartável, use `tests/test_plus_research_grid.py`, `tests/test_plus_forward_group.py`, `tests/test_plus_forward.py` e as jornadas de navegador de grade e grupo. Os cenários positivos de controle injetam critérios artificiais. A jornada de navegador verifica a interrupção da sequência por amostra insuficiente.

O diagnóstico retrospectivo e o protocolo prospectivo dimensionam a reamostragem antes da apuração.
Com alfa de 5%, o piso é o maior entre a configuração, 2.000 e 40 vezes a quantidade de hipóteses,
até o limite de 100.000 reamostragens. O livro mostra o menor valor ajustado atingível. Acima de
5.000 hipóteses o protocolo permanece indisponível com esses parâmetros. Mesmo nas famílias menores,
a resolução numérica sozinha não demonstra precisão estatística nem robustez fora da amostra.

## P2 · Grade de cotação por janela

Em **Contratos e custos**, abra **Vigência documentada do contrato**. Baixe o modelo com
grade de cotação ou o modelo com grade e extrato. Registre os horários do documento que
valia no período e já era conhecido à época. A [sessão de cotação](https://www.mql5.com/en/docs/marketinformation/symbolinfosessionquote)
e a [sessão de negociação](https://www.mql5.com/en/docs/marketinformation/symbolinfosessiontrade)
são consultas separadas no MQL5. O horário de entrada de uma estratégia é um terceiro conceito.

O campo opcional `execution_profile.quote_schedule` tem quatro partes.

- `clock` recebe `server`. O calendário usa a data civil da base com fuso comprovado.
- `document_sha256` identifica o boletim em 64 caracteres hexadecimais minúsculos.
  O responsável pela declaração conserva o original. A aplicação verifica o formato e
  vincula o conteúdo da declaração à revisão. Não autentica o documento externo.
- `week` traz as sete listas de intervalos de segunda a domingo nas chaves `mon`, `tue`,
  `wed`, `thu`, `fri`, `sat` e `sun`. Uma lista vazia significa fechado. Um dia com pausa pode
  ser representado por `[["09:00","12:00"],["13:00","17:30"]]`. O fim é exclusivo.
  Divida horários noturnos à meia-noite. O fim do dia admite `24:00`.
- `exceptions` substitui o dia inteiro pela data do servidor. Uma data em formato
  `AAAA-MM-DD` associada a uma lista vazia fecha aquele dia. Sem exceções use `{}`.

**Conferência.** Para períodos que dividem o dia, confira a abertura em cada intervalo da
grade que intersecta a sessão de cotação. Dois trechos no mesmo bloco contam uma vez.
A revisão usa os limites pedidos. Em **Base completa por série** observa da primeira à última
abertura armazenada. Não há geração de barras, interpolação ou descarte de preços.
A cobertura sem grade distingue uma sequência contínua da presença de intervalos sem barra.
Aberturas faltantes, fora da grade, sem explicação documental ou em resolução sem suporte
impedem a avaliação estrita. A revisão exploratória conserva os avisos. Nem uma sequência sem
falhas aparentes nem uma grade local comprovam a existência de todos os ticks da fonte.

O relatório bruto por blocos continua visível. Uma lacuna intradiária heurística é considerada
uma pausa justificada somente quando a janela inteira coincide com a grade documentada
e vigente. A verificação se repete no manifesto congelado. Compare datas da revisão com
o livro do ensaio. Para reproduzir em uma base de testes, execute `tests/test_plus_quote_sessions.py`
e as jornadas de boletim e confirmação. Há uma prova com o mesmo serviço em PostgreSQL.

## P2 · Composição e contribuições da carteira

No livro de uma execução da grade selecionada, abra **Compor Ultra · carteira por ativo e tempo**. Confira a origem, o método e a situação de cada hipótese. Atualize as revisões depois de salvar o Manual verificado de cada participante.

- Só concorrem hipóteses da mesma seleção, com as três etapas concluídas, pacote reproduzido, prova técnica vigente no Tester e revisão Manual vinculada. A composição original vem do livro. A tela recebe identificadores para a escolha. Não pode enviar caminhos, código, parâmetros substitutos ou pesos.
- Os perfis compatíveis com o motor compartilhado da carteira são Donchian, EMA+ATR, Bandas com RSI, ORB, Squeeze, Estocástico, VWAP, Madrid e HA/HiLo. S09 e Pullback têm contrato individual diferente. Super ATR de cruzamento usa outra fonte e lote fixo. O Expert de Super ATR Triplo não o representa.
- Cada participante ocupa um orçamento com identificador próprio. O limite de 32 orçamentos vem de `CHDKPortfolioRiskGuard.ParseBudgets`. O teto de pesquisa da carteira é de 1% e o de uma rota é de 0,5%. Novas revisões ou mudanças só do percentual de risco não multiplicam uma condição. O índice agrupa o cálculo do sinal por ativo, tempo, definição e orientação. As ações seguem a ordem de revisão, com gestão separada. A fila de hipóteses da pesquisa pode ser maior que uma carteira.
- A simulação conjunta de volumes fixos não recalcula as propostas individuais. Cada entrada usa os negócios do Tester de origem. As reservas limitam lotes e exposição antes do resultado da saída. A estimativa de margem usa a referência de cada lado, soma os valores brutos sem abatimento por hedge e conserva 20% de folga. Saldo fechado, maior perda no dia/semana e queda desde o pico são verificados na ordem dos eventos. As operações se sobrepõem até a liquidação. A exposição real exige a medição no teste conjunto.
- Compare **Sem a rota** e **Contribuição**. A segunda é a diferença entre a projeção completa e a mesma carteira sem o participante. O valor já leva em conta as operações que passam a caber na ausência dele. Somar as contribuições não reconstrói o resultado. Repita a composição apenas para verificar as mesmas provas. Escolher uma combinação após inspecionar resultados é uma nova decisão de pesquisa.
- Baixe a composição para preservar a escolha e verifique a reprodução. O arquivo desta etapa descreve a carteira congelada. O pacote de execução no Tester é preparado separadamente, após identificar a fita de mercado. Nada é ativado na conta.

A tabela aditiva `_plus_ultra_plans` conserva cada revisão por conteúdo. Exercite o índice, as contribuições, a indisponibilidade de origens e a leitura pelo navegador com `tests/test_plus_portfolio.py` e `tests/test_plus_portfolio_browser.py`. O cenário de 10 mil condições sintéticas mede a correção da distribuição de sinais no índice Python. A capacidade do Expert requer ensaios específicos e permanece limitada pelos orçamentos do guarda.

## P2 · Teste conjunto do Ultra em DEMO

Os comandos abaixo abrem testes isolados e exigem confirmação explícita. Não use em conta REAL. Mantenha os arquivos da tentativa para permitir conferência após uma interrupção.

1. No livro, escolha uma composição, abra **Teste conjunto do Ultra em DEMO** e confira o servidor e a fita. Prepare os ticks em **Dados** para todo o intervalo de procura. A base precisa distinguir a ordem dos eventos que têm o mesmo milissegundo. Não são criados ticks artificiais. A estimativa inicial considera duas fitas e exige espaço adicional para perfil, histórico, fontes, diários e relatório.
2. Na mesma instância DEMO hedging, use **Preparar arquivo e fita de mercado**. O Plus reproduz a composição, lê as [propriedades do ativo](https://www.mql5.com/en/docs/constants/environment_state/marketinfoconstants) e da [conta](https://www.mql5.com/en/docs/constants/environment_state/accountinformation), verifica o servidor e grava uma nova tentativa. O login fica fora do arquivo baixável. Mudança de conta durante a preparação ou entre preparação e lançamento invalida a conferência.
3. O arquivo destinado ao Expert é um JSON canônico vinculado aos módulos gerados. No início, o Expert [lê os bytes](https://www.mql5.com/en/docs/files/filereadarray) e [compara o SHA-256](https://www.mql5.com/en/docs/common/cryptencode) com a composição da compilação. Uma edição exige nova preparação e novo binário. O código, pacote, contrato, período, inputs, relatório e hashes do diário estão vinculados à tentativa.
4. Somente após conferir o pacote, marque a declaração e clique em **Executar carteira no Tester**. O serviço reserva o uso exclusivo e a sessão privada, compila e verifica o binário anterior ao lançamento. A plataforma pode sincronizar o histórico. A simulação usa o modo de ticks reais. A carteira conserva uma posição por responsável, precedência de revisão, limites individuais e agregados, controle de margem, reservas do guarda e liquidação ao encerrar a fita.
5. A comparação verifica os eventos da fita, inclusive flags e ordinais, o histórico, a [virada de barra](https://www.mql5.com/en/docs/series/itime), as regras, sinais, recusas, ordens, negócios, custos, posições, saldo final e diário de reservas. Igualdade de preços com flags diferentes não basta. As propostas são conferidas com a mesma entrada congelada do cálculo em Python. O perfil é vinculado ao conjunto de fontes observado. [Ticks](https://www.mql5.com/en/docs/series/copyticksrange) e barras não são intercambiáveis.
6. Os prazos iniciais para pesquisa são 10 ms por tick e 100 ms na virada de barra. A medição com [GetMicrosecondCount](https://www.mql5.com/en/docs/common/getmicrosecondcount) inclui o trabalho do Expert durante o evento. Atrasos, cobertura incompleta, perda de evento, falha de gestão ou conciliação pendente impedem confirmação técnica. Sem ao menos duas posições simultâneas, o passe não demonstra concorrência. A comparação com a projeção separa composição do resultado e mudança de trajetória.
7. Para uma tentativa interrompida, atualize o histórico e use **Conferir arquivos sem repetir passe** quando disponível. A conferência lê os artefatos protegidos da sessão após verificar o proprietário. A recuperação não recompila nem chama o Tester. Sem os arquivos necessários, preserve a ocorrência. Uma nova tentativa tem outra autorização.

O resultado conjunto de procura não comprova desempenho econômico fora da amostra e não ativa negociação. A capacidade comprovada é a do conjunto, período e ambiente efetivamente medidos. Para outro conjunto, repetir a medição.

A tentativa conserva os bytes de configuração em `Tester.request` e compara o arquivo de lançamento com essa cópia antes de iniciar o teste. O lançador remove seu temporário ao terminar. A conferência verifica o SHA-256 da cópia, dos parâmetros e do executável. Se o temporário tiver sobrevivido a uma interrupção, os bytes também precisam coincidir. O teste de regressão em `tests/test_plus_ultra_launch.py` percorre a montagem da configuração, a limpeza e a nova leitura com processos simulados. O vínculo ao banco aceita um diretório absoluto de socket PostgreSQL com porta explícita, usuário, banco e opções do esquema. Endereços ambíguos impedem a preparação.

Para verificar o serviço sem MT5 real use `tests/test_plus_ultra_native.py`, `tests/test_plus_portfolio.py` e `tests/test_plus_ultra_native_browser.py`. A prova física precisa de um passe autorizado em DEMO com dados documentados e revisão original compatível.

## P3 · Tempos, livro e retomada de lotes

Depois do lote, abra **Desempenho da última tentativa**. A tela mostra o tempo do executor e as barras efetivamente calculadas. No quadro de etapas, cada linha tem a duração exclusiva, o número de chamadas, a mediana e o percentil 95. As medições de uma etapa interna não voltam a contar no tempo de sua etapa externa. O restante fica na coordenação. A revisão e a resposta do navegador precisam de medidas próprias.

- O monitor expandido e os resultados exibem 50 itens por página. **Em curso** leva à linha do trabalho ativo. Pausar ou retomar usa o identificador da linha, inclusive na última página. Solicitar um livro consulta o ensaio correspondente, com suas curvas e dados originais.
- O monitor verifica se há trabalho ao enviar o pedido e novamente ao receber o aceite da fila. Se a primeira consulta ocorreu antes do cadastro, ele repete a consulta a cada 200 ms por até 2,4 s antes de voltar ao intervalo ocioso. Um lote concluído sem atualização visível aparece como sem amostra.
- A atualização visível mede o intervalo desde o pedido de progresso até o quadro seguinte à alteração da tela. Usa até as 120 últimas consultas concluídas da versão em exibição. A aba em segundo plano e as sondagens posteriores ao fim ficam de fora. O p95 é a observação de posição `ceil(0,95 × n)` na amostra ordenada. Há um aviso ao superar dois segundos ou em falha de consulta durante a execução. Inspecione também o número de amostras e o pior tempo na medição de aceitação.
- Durante uma tentativa sequencial, a leitura dos preços já decodificados pode ser reutilizada por até quatro revisões, com limite estimado conjunto de 32 MiB para os quadros e manifestos. Cada reutilização confere novamente o manifesto e os blocos persistidos. A referência é exclusiva do lote e da base. O limite da leitura reutilizada não é um teto para a memória do processo. A fita de ticks tem tratamento separado.
- No lote local com identidade verificável, a mesma transação publica execução, referência aos dados de origem, livro, trajetória e situação do item. O índice parcial usa o identificador da execução para buscar só o resumo mais recente compatível. Antes do reuso, a conferência do resumo inclui as operações gravadas, os parâmetros, as métricas e o recorte. Os registros antigos permanecem legíveis e não recebem prova retroativa. Uma publicação interrompida precisa retornar ao ponto anterior ou aparecer concluída com todos os registros. Uma recuperação bem-sucedida mantém o mesmo identificador e não duplica o livro. Repetir com outras barras, regras, custos ou outra assinatura de motor exige nova avaliação.
- Na conferência de VWAP, as janelas coincidentes compartilham a leitura dos preços. A série de cada janela precisa preservar a abertura do primeiro dia, a disponibilidade do volume e os limites de causalidade. Os testes comparam as assinaturas de cada contexto e vetam a substituição de uma decisão.

O teste de encerramento do processo de gravação usa somente um filho da suíte e SQLite temporário. Interrompe o processo antes e depois da confirmação no banco e confere identificadores, operações, referências e histórico na reabertura. Outro teste retém a última atualização do monitor e exige que o estado terminal seja publicado com a duração preenchida.

Para reproduzir as verificações locais use `tests/test_plus_batch_performance.py`, `tests/test_plus_batch_performance_pg.py`, `tests/test_plus_batch_performance_browser.py`, `tests/test_plus_backtest_browser.py` e `tests/test_vwap_events.py`. Rode em série com bases temporárias. Confira o orçamento do host antes de aumentar o período e compare a quantidade de cálculos e os recibos de sinal, operações, vetos, curvas e capital, além do tempo.

A expansão do monitor por clique deve manter as linhas na janela mesmo no fim do formulário. A tabela tem rolagem própria. O cabeçalho libera a rolagem da página quando o zoom faz os controles ocuparem mais de um terço da tela ou o conjunto ficar maior do que dois terços. As consultas seguintes preservam a navegação do usuário. A medição externa abaixo considera as respostas do monitor com a área das linhas dentro da janela e aguarda dois quadros do navegador a partir da resposta. O relógio começa no pedido local.


### Primeira medição dos lotes

Linux, SQLite, um trabalhador e lote em primeiro plano. Três tentativas com a mesma seleção de pesquisa, 911.610 barras em 14 cálculos e perfil financeiro de teste. Os dois grupos conservaram sinais, preenchimentos, recusas, 17.208 operações simuladas e curvas. O reuso conservou os identificadores. O controle usou o código de efb76d14c9f6 com a mesma instrumentação da medição. Revisão de dados, aceitação do pedido e tempo do navegador ficam fora da duração do executor.

| Medida do lote maior | Controle | Nesta revisão |
|---|---:|---:|
| Execução mediana em segundos | 150,06 | 84,29 |
| Barras por segundo na mediana | 6.075 | 10.815 |
| Captura mediana em segundos | 13,15 | 13,03 |
| Livro e trajetória na mediana em segundos | 54,63 | 22,04 |
| Reuso mediano em segundos | 42,73 | 14,11 |
| Maior pico do processo em MiB | 572,8 | 535,0 |

No navegador com a aba visível, o p95 do pedido até a atualização do monitor foi de 74,2 ms em 5 amostras do lote de sete e de 194,7 ms em 93 amostras do lote maior. O pior tempo observado neste último foi de 524,3 ms. A meta de dois segundos refere-se ao p95 nessa bancada. Repetir no computador de destino. As medições de tempo não qualificam uma estratégia ou um passe nativo.

Ao repetir a conferência do VWAP com as 480 janelas sintéticas de 1.500 barras, o controle de 3ceaeb62dfb6 levou 20,40 s e a conferência com leitura compartilhada levou 0,22 s na mediana de duas tentativas por versão. As janelas tiveram a mesma assinatura. A série estável não gera entradas. Os cenários com compras, vendas e divergências estão na suíte de regressão.
## P3 · Relógio da grade simulada

A verificação de compra e venda da grade simulada usa um relógio local controlado durante as etapas que exigem a mesma barra. O serviço continua recusando cotação antiga, alteração de preço e troca de titular. A troca de minuto entre a sincronização e uma prévia ou confirmação tem uma prova separada. A última cotação muda de barra, mantendo o bid e o ask. O comando deve ser recusado e o livro deve permanecer sem execução até nova sincronização.

Para conferir use `tests/test_mt5_plus_live_grid.py` e `tests/test_mt5_plus_chart_trading.py`. Nenhum teste abre terminal ou autoriza negociação.

## P3 · Retomar uma revisão sem repetir o que terminou

Antes do primeiro clique, a seleção de lote mostra a cobertura de todas as fontes disponíveis.
Ao escolher apenas o ativo ou apenas o tempo, ela restringe a cobertura a esse conjunto.
A escolha completa usa a fonte efetiva do robô. Uma série ausente não ganha datas de outra série.
Em **Dados**, a montagem abre com a cobertura do período de origem e a exportação múltipla
mostra os extremos do inventário. Esses valores preliminares não marcam caixas, não fazem
downloads e não forçam um período único. Uma alteração manual continua em **Personalizado**.

No resumo do lote, confira **Calculados**, **Reutilizados**, **Falhas** e **Pendentes**.
Uma linha que ainda não entrou ou foi interrompida continua pendente. Uma falha de cálculo
permanece identificada como falha técnica. Os quatro números somam o tamanho da fila.
As exclusões pertencem à seleção anterior e permanecem fora dessa conta.
Ao receber o encerramento da fila, a tela consulta o monitor imediatamente e descarta uma resposta anterior ainda em trânsito. Os comandos ficam inativos enquanto aguarda a situação atual.

1. Pare uma linha, cancele o lote ou confira o limite que encerrou a tentativa. Uma linha parada
   não impede o restante da fila de avançar. Antes de publicar um resultado, o monitor confere
   a pausa e a interrupção inclusive durante uma consulta de reuso.
2. Abra **Revisar retomada do lote**. O comando aparece no último lote local do Plus quando
   existe um plano original com trabalho interrompido ou falho, sem dono ativo. Se houve
   cancelamento antes de congelar a origem ou se o plano é antigo e omite a seleção, revise
   um novo lote. Os resultados anteriores permanecem no histórico.
3. Confira janela, identificação da revisão, quantos testes serão preservados e quantos
   itens serão processados. O limite de admissões e o tempo são cumulativos. Se o limite
   encerrou a tentativa, ajuste o orçamento antes de prosseguir.
4. Use **Confirmar retomada do lote**. Este comando mantém o identificador, a seleção,
   as fontes congeladas, a versão e o protocolo de pesquisa. Os parâmetros do formulário
   acima só entram em outro lote. Uma mudança das barras da base atual não substitui os
   blocos congelados. Alteração dos blocos originais, do plano ou dos resumos de resultados
   interrompe o pedido. O código e a configuração de cálculo precisam continuar compatíveis.
5. Cada tentativa registra os resultados recuperados por checkpoint. O livro final conserva o
   identificador original de cada item. O mesmo pedido de retomada não deve ser enviado de novo
   após uma troca de executor, de resultado ou de histórico. Atualize a tela em uma segunda janela.
   A retomada não oferece caminho para reenviar ordens ou repetir um passe nativo.

Para conferir, use `tests/test_plus_batch_retry.py`, `tests/test_plus_batch_retry_browser.py`,
`tests/test_plus_batch_retry_pg.py`,
`tests/test_batch_budget.py` e os testes de controle do monitor. Os casos incluem limite,
cancelamento, interrupção individual, reuso, troca de dados da base, falha técnica e alteração
da prova. Há cenários específicos para uma falha inesperada do monitor entre duas gravações e para uma pesquisa cronológica retomada sem nova reserva ou acesso à janela final. A verificação de integridade do resumo que orienta a fila não substitui a
reprodução dos sinais, das curvas e da trajetória exigida para avaliação do preset.

### Ambiente numérico de uma revisão

O cálculo individual já distinguia as versões do Python, do pandas e do NumPy. A revisão e o plano de recuperação podiam manter a mesma assinatura depois de uma mudança de versão. Em um ensaio interrompido, o servidor aceitou continuar o lote com outro ambiente. Essa execução ficou fora do aceite.

A assinatura do motor, a revisão, o plano e a identidade individual passaram a considerar o mesmo conjunto de versões. A retomada manual ou automática por Dados e Backtests recusa a divergência antes de abrir a fila. Os registros anteriores continuam disponíveis para consulta.

Para recuperar o plano, confira as versões registradas no contexto da revisão e na identidade de execução. Se o ambiente original não estiver disponível ou o plano for anterior ao registro das versões, faça uma revisão nova e recalcule a seleção. Preserve os resultados antigos para comparação.

Execute `python -m pytest -q tests/test_plus_batch_environment.py tests/test_plus_batch_retry.py tests/test_plus_battery_retry.py`. Os testes mudam a versão informada de um componente por vez. Uma revisão antiga precisa ser recusada, sem alterar o plano, as reservas ou os resultados. Depois de restaurar as versões, a primeira combinação concluída deve conservar o mesmo identificador.

Na verificação local, passaram 297 testes de regressão, 7 de navegador e 5 de PostgreSQL isolado. O diagnóstico offline teve 16 itens em ordem, dois avisos e nenhuma falha.

### Identidade dos itens pendentes na retomada

Uma interrupção mudava a busca de resultados para os itens que ainda não tinham sido admitidos. A retomada explícita podia recalcular um caso já coberto pela opção de reaproveitamento. Na busca pelo último plano, um novo resultado de outro lote podia entrar em conflito com uma reserva já feita.

O Plus preserva o que já foi concluído pelo próprio lote. Mantém o identificador reservado a cada tentativa. Para itens ainda sem reserva, a retomada explícita usa a escolha gravada na revisão. A busca verifica a identidade de execução e a série congelada, mesmo após atualização da base.

A opção **Reusar execuções idênticas** corresponde à antiga **Pular o que já foi testado**. Quando está desmarcada, uma combinação nova segue para cálculo. Quando está marcada, o Plus só reaproveita o resultado compatível com a série, o código, o ambiente e as regras da revisão. Ao retomar, os itens já concluídos pelo lote conservam os identificadores em ambos os casos. Uma tentativa com reserva mantém o identificador que recebeu. A confirmação de um protocolo de pesquisa continua sujeita às regras de acesso ao período reservado.

Execute `python -m pytest -q tests/test_plus_batch_pending_reuse.py tests/test_plus_batch_retry.py tests/test_execution_cache_identity.py`. Os casos cobrem mudança das barras antes e depois da revisão, execução com e sem reuso, reabertura em outra sessão e resultado concorrente gravado depois da falha.

Dos seis cenários iniciais, três reproduziram o problema antes da mudança. Após o reparo, passaram os 59 testes dirigidos de fila, reserva e identidade em Linux. O diagnóstico de desenvolvimento registrou 16 verificações positivas, dois avisos e nenhuma falha. A primeira passagem ampliada foi interrompida por pressão de memória após 207 aprovações. Ela ficou fora da contagem. A descrição da revisão acompanha as verificações complementares.

#### Conferência de um lote interrompido

1. Em uma base de teste, salve a referência antes de pedir as variantes. Guarde os identificadores da referência e os da nova revisão. Anote a origem, os contratos, as janelas, os parâmetros e as versões numéricas.
2. Interrompa pelo monitor depois de pelo menos uma gravação. Guarde os identificadores concluídos e a quantidade de pendentes. Reabra a aplicação e confirme a retomada do plano original sem editar a seleção.
3. Para cada tentativa, confira se a soma de cálculos novos, resultados reutilizados, falhas e pendências coincide com o total admitido. As exclusões ficam na revisão. O total reutilizado da última tentativa inclui os livros preservados das anteriores. Conte cada identificador apenas uma vez ao consolidar o lote.
4. Compare a ordem e os identificadores no monitor, no histórico paginado e na matriz. Na mesma base, uma nova consulta deve abrir o mesmo livro. Para testar o recálculo, prepare outra base só com as mesmas entradas. Confira sinais, vetos, operações, custos e curvas por barra. Nessa segunda base, espere identificadores próprios.
5. Registre o tempo do executor e o p95 das consultas de progresso por tentativa. A coincidência entre recálculos no mesmo motor não comprova a execução no Tester nem a generalização do preset.

## Resultado por posição após custos

A variação do preço e os custos de uma mesma posição podiam se anular em unidades decimais e deixar um valor residual no cálculo binário. O sinal desse resíduo mudava as contagens de ganhos e perdas e podia afetar o fator de lucro. A soma de resultados também podia reduzir o próximo lote em um passo no limite do orçamento.

O backtest e a reavaliação do Laboratório usam o mesmo cálculo para a variação por lote, a comissão de cada lado e o swap por noite no modo em pontos. O cálculo acumula os valores na escala do tick e só faz a divisão ao consultar o resultado. As marcações incluem apenas custos incorridos. As parciais usam passos inteiros de volume. Na simulação por risco, o orçamento da próxima ordem parte do saldo decimal, com os fluxos externos separados do desempenho.

Refaça a revisão e o cálculo dos testes anteriores antes de comparar resultados, promover um preset ou escolher entre condições. A identidade do cálculo inclui a implementação da apuração. A consulta aos livros históricos preserva os valores originais. Um resultado pequeno com sinal legítimo continua valendo, sem arredondamento prévio a centavos. Um empate entra no total de operações e fica fora dos dois grupos de ganho e perda.

Execute `python -m pytest -q tests/test_backtest_money.py tests/test_backtest_quote_grid.py tests/test_trade_resim.py tests/test_floating_equity.py`. Confira o resultado do livro e o da reavaliação, as marcações, os dois sentidos, as parciais e os custos. Repita com uma retirada antes do próximo sinal e com a comissão um pouco acima e abaixo do ponto de empate.

Os 19 casos novos falharam no código anterior e passaram com a correção. Em Linux, passaram 313 testes de regressão, incluindo esses 19, mais 5 de navegador e 6 de PostgreSQL isolado. O diagnóstico offline teve 16 itens em ordem, dois avisos e nenhuma falha.

Para conferir o limite, use saldo inicial de 100.000, risco de 1%, passo de 0,01 e valor do tick de 1 por lote. Três alvos rendem 769,20, 774,90 e 780,90. O saldo de 102.325 admite 40,93 lotes com stop de 25 ticks sem outros custos. Com uma retirada de 0,000000000001, a ordem seguinte admite 40,92. A retirada infinitesimal é um controle do limite matemático. A moeda e a precisão da corretora exigem confronto separado com o terminal.

## P3 · Catálogo de condições por ativo e tempo

As revisões de um grupo têm dois usos no livro, em **Compor Ultra**.

- **Reunir todas as condições prontas** confere a seleção, a revisão Manual, o ensaio original, os dois passes, a reserva e as assinaturas. O catálogo é um arquivo de pesquisa para o mesmo ativo, tempo, protocolo, histórico e modelo financeiro. A lista informa quantas hipóteses da reserva têm revisão compatível e explica as ausências. Mudar o conjunto durante a conferência invalida o pedido. O resultado salva todas as condições prontas na ordem do grupo. O arquivo registra a referência a cada pacote e cada prova. Guarde também os originais.
- A composição para o **Tester** continua usando as caixas de seleção e o teto da carteira. Cada participante exige um orçamento de risco separado. O Expert admite até 32 por plano. Não se divide uma carteira maior em testes independentes para inferir o resultado conjunto. Apenas a composição com orçamentos e o teste do Expert passam pela conferência de margem, custos e prazos de decisão.

O limite de 4.096 condições no catálogo acompanha a grade da pesquisa por grupo, com no mínimo duas revisões. A capacidade efetiva depende de dados, orçamento e aprovações. O índice confere a ordem dos participantes acionando todas as definições de sinal em cada um dos sete eventos. Cada definição é compartilhada pelas condições correspondentes. Os testes sintéticos de despacho cobrem até 10.000 condições e também verificam os casos esparsos, simultâneos, duplicados e corrompidos. Esse ensaio mede roteamento com sinais já disponíveis. A velocidade de cálculo dos indicadores, a disputa por margem e os prazos do Expert dependem do teste nativo específico.

Repetir com `tests/test_plus_catalogue.py`, `tests/test_plus_portfolio.py` e `tests/test_plus_portfolio_browser.py`. O catálogo não pode ser usado como pedido de execução.

## P3 · Agrupar gatilhos de entrada

Em **Compor Ultra**, reúna as condições prontas da seleção. Abra o catálogo salvo,
confira os responsáveis e use **Projetar o catálogo com risco compartilhado**.
Escolha o teto da carteira e acione **Agrupar e medir a carteira**. O novo plano
exige pelo menos um agrupamento e entre dois e 32 responsáveis independentes.
O catálogo inteiro conserva até 4.096 condições do grupo. Esse limite de representação
não afirma capacidade de execução ao vivo. As credenciais e as ordens da conta ficam fora do estudo.

- BB/RSI admite variar a largura das bandas ou o limiar de RSI. Squeeze admite variar
  a largura do Keltner ou a duração da busca. Uma alteração por hipótese em torno de uma
  referência. Saída, stop, risco, ativo, fonte, tempo, motor, orientação, demais parâmetros
  e método operacional precisam coincidir no mesmo grupo. Outras regras ocupam orçamentos distintos.
- A posição pertence ao responsável com o identificador MT5 do grupo. Em cada barra as
  condições mantêm a prioridade da seleção original, inclusive quando o controle já saiu da grade.
  Só a primeira condição satisfeita dá origem à proposta. Uma recusa não promove a próxima.
  Os filtros de entrada e de risco ainda precisam autorizar a proposta.
- O estudo parte das operações dos livros individuais. Dois negócios do mesmo grupo na mesma
  barra só entram uma vez na projeção, pela prioridade original. Uma segunda entrada da mesma
  condição no mesmo intervalo invalida o modelo. A contribuição marginal remove o responsável
  inteiro. As trajetórias individuais deixam de representar fielmente os sinais possíveis
  quando muda a ocupação. Só o passe em conjunto verifica as novas decisões.
- Antes da geração, o servidor reproduz os pareceres, o catálogo, a atribuição e o estudo.
  O arquivo de teste vincula os membros às revisões pelo identificador da origem e pelo
  resumo SHA-256 de cada rota. Guarde o catálogo e a composição com a evidência do passe.
- O gerador especializa apenas o trecho do gatilho nas fontes reconhecidas dos dois perfis.
  As condições de cada eixo estão ordenadas da mais permissiva até a mais restritiva.
  Duas contagens por direção identificam o conjunto atendido. O menor índice original
  entre os acertos define a precedência. Compare a conferência por barra com a decisão do
  Expert. Ausência, duplicidade ou divergência na quantidade ou na escolha impede equivalência.
  O recibo distingue ativações, coincidências de menor prioridade e intenções de entrada.

Em Linux e Windows, execute `tests/test_plus_ultra_groups.py` e a jornada de agrupamento
de `tests/test_plus_portfolio_browser.py`. A conferência dos dois métodos usa as próprias
estratégias Python como referência independente para cada condição. A prova de escala usa
valores artificiais. Medir a latência com os ticks, operações e recursos do ambiente alvo
continua necessário antes de aprovar o desempenho do Expert.

### Conferência com o MetaEditor

Em Linux, um perfil Wine de compilação isolado recebeu as fontes reconhecidas dos nove
perfis. A grade artificial com 4.096 condições, nove responsáveis e os dois agrupamentos
gerou 69 arquivos e um pacote de 523.146 bytes. O MetaEditor concluiu em 47,33 s sem
erros ou avisos. Foram conferidas as assinaturas do pacote, das fontes e do binário.
A prova foi feita sem abrir um terminal ou um agente de testes.

Para repetir a parte lógica, use a lista de condições e a referência de
`tests/test_plus_ultra_groups.py`. Confira os sinais por condição, o desempate e as
saídas. Numa segunda série de ensaios com dados locais, a grade artificial de 2.048
alternativas por família foi fixada antes do cálculo. As duas direções coincidiram
em 1.500 barras para cada condição. As mesmas decisões foram verificadas ao truncar
as barras em 48, 301, 774 e 1.197. A grade de sinais e a de compilação são provas
independentes. O código gerado exige nova conferência da carteira efetiva e do parecer
de cada origem no fluxo do Tester.

## P3 · Conferência de pareceres por composição

A seleção mantém a mesma identidade das revisões individuais. Para ler os pareceres de cada
etapa, o serviço consulta no máximo 64 identificadores por vez. Reconfere o conteúdo de
cada documento, a origem, a decisão e o acesso anterior. A ordem de leitura segue o
plano registrado, independentemente da ordem do banco.

A composição guarda provisoriamente a correspondência entre ensaio, conteúdo e veredito da
reserva. O primeiro participante confere a cadeia do grupo. Os seguintes precisam corresponder
a essa mesma fotografia. Ao terminar, o serviço lê e confere as três etapas novamente. A
mudança de uma decisão invalida toda a composição. Uma tentativa posterior começa sem o
resultado provisório da anterior. Conferência dos preços, reprodução do Manual e comparação
com o Tester continuam individuais.

O teste de regressão em `tests/test_plus_forward_group.py` inclui consultas repetidas,
contagem dos acessos SQL, alteração do ensaio, mudança de parecer no meio da verificação e
tentativa de reutilizar uma conferência encerrada. O cenário também é exercitado no PostgreSQL.

Durante cada etapa do grupo, a referência é reproduzida nas mesmas observações de cada
hipótese. Se o recibo do controle coincidir integralmente, a avaliação adversa e
a estatística da referência podem ser compartilhadas dentro da etapa. Uma diferença
interrompe a avaliação. A comparação das diferenças diárias continua individual, assim
como a apuração de cada candidato. O orçamento conserva o custo máximo sem esse reuso.

Para medir a reconstrução dos pareceres, foram preparados 16, 128, 512, 1.024 e 4.096
ensaios fictícios com resultados das três etapas em SQLite em memória. Cada tamanho
foi lido cinco vezes em cada versão. No maior, uma leitura completa passou de 12.288
para 192 consultas à tabela de pareceres, com mediana de 1.755,34 ms antes e
714,51 ms depois. Os cinco tamanhos mantiveram a ordem e a assinatura da cadeia.
A medição cobre uma leitura. A composição inteira faz outras conferências e repete
a leitura antes de terminar.

## P3 · Conferência dos ciclos antes de gravar

Na captura, a origem é decodificada e validada antes da gravação. Depois de confirmar a
transação, o serviço relê o manifesto e cada bloco persistido. Só conserva o resultado da
decodificação se as assinaturas permanecerem idênticas. A próxima tentativa lê a base de novo.
A suíte em `tests/test_dataset_snapshots.py` substitui o manifesto, altera o último bloco e
retira um bloco em três cenários independentes após a transação. Os três impedem a captura.

Cada operação financeira publicada precisa de uma trajetória com começo, fim, direção,
exposição máxima, horários, preços e resultado compatíveis. A publicação e a tela usam a
mesma verificação de origem, sequência, exposições, tempos e valores monetários observados.
A gravação recusa um ciclo ainda aberto e uma correspondência incompleta entre operações
e trajetórias. Um corte explícito de pesquisa ainda pode pedir um resumo histórico
de observações anteriores ao fechamento.

O livro usa os pontos validados diretamente na conferência. A tela de trajetória monta,
quando consultada, a duração, os extremos de resultado observado e os tempos de cruzamento.
As comparações do PostgreSQL continuam respeitando a precisão de armazenamento da tabela.
A conversão do texto ISO de um instante pode ser compartilhada entre início, fim e
disponibilidade no mesmo relógio durante a leitura. A capacidade é de 32 textos recentes.
Nenhum instante convertido é reaproveitado em outra leitura ou para outro fuso.

Para verificar use `tests/test_trajectory_cycles.py`, `tests/test_trajectory_store.py`,
`tests/test_plus_batch_performance.py` e `tests/test_plus_batch_performance_pg.py`.
A comparação inclui saída parcial, swap, resultado final, evento intermediário inválido,
mudança de fuso e integridade das observações após ler o livro. Antes de usar as medições
como referência para outro computador, repetir os lotes com os mesmos insumos e recibos.

### Tempo de leitura e registro por ciclo

Linux, SQLite, um trabalhador e lote em primeiro plano. Três tentativas com a mesma seleção de pesquisa, 911.610 barras em 14 cálculos e perfil financeiro de teste. Os dois grupos conservaram sinais, preenchimentos, recusas, 17.208 operações simuladas e curvas. O reuso conservou os identificadores. O controle usou a publicação em conjunto da primeira medição. Revisão de dados, aceitação do pedido e tempo do navegador ficam fora da duração do executor.

| Medida do lote maior | Controle | Nesta revisão |
|---|---:|---:|
| Execução mediana em segundos | 84,29 | 63,54 |
| Barras por segundo na mediana | 10.815 | 14.347 |
| Captura mediana em segundos | 13,03 | 8,81 |
| Livro e trajetória na mediana em segundos | 22,04 | 8,17 |
| Reuso mediano em segundos | 14,11 | 9,64 |
| Maior pico do processo em MiB | 535,0 | 539,7 |

No navegador com a aba visível, o p95 do pedido até a atualização do monitor foi de 89,0 ms em 5 amostras do lote de sete e de 308,6 ms em 72 amostras do lote maior. O pior tempo observado neste último foi de 355,8 ms. A meta de dois segundos refere-se ao p95 nessa bancada. Repetir no computador de destino. As medições de tempo não qualificam uma estratégia ou um passe nativo.

Entre a confirmação e o primeiro quadro do monitor, o navegador levou 3,26 s no lote maior. Na versão de controle dessa etapa, levou 3,48 s. Essa primeira espera inclui a conferência da revisão. Na sequência, o p95 das atualizações passou de 194,7 para 308,6 ms, ainda dentro da meta. Houve uma medição de navegador por versão e tamanho. Os tempos do navegador e o consumo de memória podem variar entre tentativas.
## P3 · Período entre as telas da base

1. Em **Dados**, abra **Exportar** na linha de uma série. Altere os dias e use **Gráfico no período**, **Estudar no período**, **Backtest no período**, **Usar como origem da montagem** ou **Iniciar exportação múltipla com esta série**. Os dois últimos comandos reiniciam a seleção do formulário correspondente. Nenhum deles grava ou baixa dados. Abertura pela barra lateral continua independente.
2. Ao voltar do gráfico à lista, os dias do gráfico passam para aquela série. Um recorte de EURUSD não se aplica automaticamente a GBPUSD. Gráfico, estudo e teste individual preservam uma escolha por ativo e tempo da fonte enquanto o formulário estiver aberto. O primeiro acesso a outra série usa sua extensão completa. Reabrir um estudo restaura os dias gravados nele. O botão **Atualizar lista** conserva as escolhas e os dias editados. Uma bateria com uma única janela escolhida usa esse recorte. Em caso de mistura, a bateria alerta e inicia com a base completa de cada série.
3. Em **Usar a fonte e o período**, o gráfico, o estudo e o teste individual levam os dias da origem para as demais telas. No cruzamento de Super ATR, essa origem é M1. O limite de barras continua próprio de cada tela. Um estudo salvo recupera o pedido daquela revisão, inclusive suas datas. Um estudo de um snapshot continua vinculado ao conteúdo congelado.
4. Na revisão de lote, **Derivar de** e **Preparar extração** levam os dias explícitos ao formulário. Na montagem em conjunto, confira se deseja respeitar o recorte ou marcar a origem inteira. A opção exige nova autorização. A atualização incremental continua com seu próprio modo e não é disparada ao abrir a tela.
5. Confira os cenários de retorno do gráfico, reabertura de estudo, troca de ativo, seleção múltipla e limites de uma derivação em `tests/test_plus_series_period_browser.py`. Em uma série contínua de três dias de 1 minuto, a seleção apenas do dia intermediário deve produzir 288 barras completas de 5 minutos naquele dia.
## P3 · Interrupção e retomada em Dados

Em **Dados**, a bateria trabalha apenas com as séries marcadas. A fila de **Backtests** continua aceitando o cruzamento de ativos e tempos. As duas telas preservam históricos próprios. O controle da prévia admite uma fila local dessas duas por vez. Se houver um executor ocupado, confira **Atividade** antes de continuar. Uma leitura paginada conserva os totais da seleção e as exclusões ao trocar de página.

- Para interromper somente um teste, use a ação da linha no monitor. Se todas as linhas restantes estiverem pausadas, pode-se liberar primeiro qualquer uma que ainda não entrou no cálculo. Uma linha em execução aguarda o próprio comando. **Cancelar bateria** pede interrupção do conjunto. Uma gravação que já alcançou o limite de confirmação pode terminar. Confira o resumo do livro.
- Se o cancelamento chegar ainda no preparo, o aplicativo informa que a execução não começou. Para uma seleção nova sem plano gravado, faça outra revisão. Se estava retomando, a tentativa cancelada conserva o livro e a opção de continuar o mesmo plano enquanto sua revisão permanecer inalterada.
- Ao voltar a **Dados**, a tela recupera a última bateria. Um resultado com falhas técnicas ou pendências mantém o motivo. Se houver oferta de retomada, revise o total a manter e o limite que encerrou a tentativa. Confirme no painel dessa bateria. O serviço confere novamente a revisão e o livro. A seleção atual do inventário não altera este comando.
- O painel soma calculados, reutilizados, falhas técnicas e pendentes. Exploratórios é uma classificação dos resultados com cálculo, inclusive os recuperados. A interface exibe a página atual e as últimas mensagens. A API sem parâmetros de página preserva o resumo antigo da bateria para os clientes existentes.
- A identificação de outro executor vivo indica uma leitura de seu último checkpoint. Consulte o monitor da instância que o iniciou. A prévia não assume um passe em outra sessão.

Os testes em `tests/test_plus_battery_retry.py`, `tests/test_plus_battery_retry_pg.py` e `tests/test_plus_battery_retry_browser.py` exercitam alteração de dados depois da parada, bloqueio de duas filas, pausas com escolha fora de ordem, troca indevida de fluxo, perda de um recibo e repetição do pedido. O limite do cálculo em Dados continua em um trabalhador. As curvas ficam no livro, sem retenção de todas as séries pelo monitor.
## P3 · Exclusões antes de confirmar

Em **Backtests** ou **Dados**, abra a revisão do lote e confira **Fora da fila por motivo principal**. A soma das causas corresponde às combinações bloqueadas. Por exemplo, uma combinação com amostra curta e sem contrato entra apenas em amostra curta se essa for a primeira causa. As demais restrições seguem na linha. Um método descartado antes de gerar uma variação continua na relação de incompatibilidades de métodos.

- **Filtrar revisão** separa os pedidos elegíveis, todos os excluídos ou um motivo específico. Confirme sempre pelo total do cabeçalho. O filtro de visualização preserva todos os elegíveis do pedido, mesmo quando estão ocultos.
- **Conferir contratos dos ativos** abre o painel da seleção. A consulta do terminal e a gravação do contrato atual requerem a ação própria. Uma atualização exige revisar novamente o lote. As condições atuais não documentam vigências anteriores.
- Para séries ausentes, confira a fonte de cada método e o período. Em Backtests, a montagem local só aparece quando é possível formar uma nova série para exploração. Quando não houver origem suficiente, confira o histórico em Dados.

A prova em `tests/test_plus_exclusions_browser.py` cruza as duas telas com três ativos, verifica a causa exclusiva de uma série com duas restrições e confirma o pedido com a linha elegível oculta pelo filtro.
## P3 · Fonte e histórico da matriz

Abra **Laboratório › Validar e comparar › Matriz de resultados** e escolha o robô. A cobertura usa a série exigida pelo método. Para o Super ATR, M1 fornece os preços e os alvos aceitos são M3, M5, M10, M15, M30 e H1. Se existir M1, a matriz também apresenta esses destinos. A coluna de M1 indica a incompatibilidade como alvo. A ação **sem base** leva à preparação da coleta da fonte. **Sem teste** indica barras disponíveis na origem e ausência de ensaio. A revisão ainda precisa conferir o intervalo, a qualidade das barras, os custos e o contrato.

A célula preenchida representa a gravação mais recente do robô, ativo e tempo. Confira origem, período, identificação e ficha do método. O painel calcula a relação de resultados positivos com as mesmas execuções exibidas nas células. Uma revisão exploratória continua impedida de entrar nessa relação. O histórico não transfere aprovação de outra janela.

- Clique em **Ver livro** para conferir a última gravação local.
- Abra **Histórico desta combinação até o ensaio selecionado** para consultar as demais variantes e períodos em páginas de 25. A página permanece vinculada ao ensaio selecionado mesmo se um novo resultado chegar depois. **Atualizar** na matriz traz as gravações mais novas. Os registros de outras estratégias, ativos, tempos e execuções do Tester não entram na consulta de livros Python.
- Na aba Backtests, **Livros de backtests locais e validações** conserva a visão geral. O HTML baixado da matriz é uma fotografia com a identificação da célula. A consulta dos livros requer acesso ao serviço local.

Para conferir o fluxo use `tests/test_plus_matrix_history.py`, `tests/test_plus_matrix_history_pg.py` e `tests/test_plus_matrix_history_browser.py`. A prova inclui inserção entre páginas, dois métodos do mesmo robô, fonte ausente e ativos com tempos diferentes.
## P3 · Leitura do catálogo e fichas de robô

A lista em **Robôs** conta todas as execuções visíveis de cada robô. A ficha informa quantas estão na tela e mostra as 20 mais recentes com gráfico reduzido. Para ver as anteriores, use o histórico do robô, ativo e período em **Laboratório › Validar e comparar › Matriz de resultados**. Um estudo cronológico identifica o protocolo. A comparação de um lote de presets aparece apenas com identificação da revisão e da janela do plano. O serviço de comparação ainda valida o plano e o recibo completo.

Os catálogos de seleção, a consulta da carteira, o Dossiê e a busca de presets usam cabeçalhos. No carregamento de baterias, o sistema busca os resumos citados em grupos de até 100 e confere o fator de lucro a partir do livro, inclusive em baterias antigas. A seleção de uma bateria abre os dados completos de um ensaio. A recuperação de operações antigas no Laboratório consulta grupos de até 32 execuções ausentes no livro. Na retomada de experimentos, a consulta de uma execução reutilizável usa o índice e o recibo de integridade. O gráfico de apresentação fica fora desse recibo.

Os testes `test_plus_catalog_summary{,_pg,_browser}.py` em `tests` registram as consultas SQL, confrontam ordem, gráfico e bateria com a leitura integral e conferem no navegador a distinção entre protocolo e revisão. A leitura integral continua disponível para o ensaio selecionado. As interfaces legadas de catálogo completo da CLI e do SDK preservam seus contratos.
## P3 · Indicação da evidência no histórico

O livro, o histórico, a tabela de lote, a ficha do robô e a matriz informam as premissas da execução salva. Em **Dados › Volume, robô e benchmark**, confira **Retorno observado**. A coluna conserva o cálculo anterior e usa o resultado mais recente de cada robô para o ativo e o tempo. O aviso corresponde ao retorno mostrado. Em empate, vale a restrição mais forte entre os resultados que produziram o valor. Passe o ponteiro sobre o retorno para identificar as execuções.

- **Não confiável · contrato ausente** indica um ensaio que declarou ausência de contrato. Atualizar o cadastro preserva o histórico. Revise a janela e execute de novo para obter um novo cálculo.
- **Histórico · premissas não comprovadas** indica falta de recibo das premissas financeiras. Registros de outras origens têm indicação própria.
- **Exploratório** mantém as restrições registradas. **Contrato documentado** ainda exige consultar a validação científica, a comparação nativa e os limites de carteira antes de qualquer promoção.
- **— vetos** indica uma contagem indisponível. **0 vetos** exige uma contagem registrada e nula. Uma operação parcial sem direção mostra **Não registrado** e fica sem regra de compra ou venda atribuída.

A conclusão de um lote local invalida a leitura anterior de **Dados** e **Robôs**. Uma leitura iniciada antes da conclusão fica impedida de repor o resultado antigo no cache. Para conferir os estados, use `tests/test_plus_saved_warnings.py` e as variantes `_pg` e `_browser`. Os testes cobrem empates, encerramento de lote, leitura simultânea, atualização posterior de cadastro, indicação no livro e preservação de registros parciais.
## P3 · Suíte completa em processos sucessivos

Em uma sessão longa de Linux, o RSS do processo de testes alcançou o limite de 1.024 MiB antes de uma comparação de janelas. A mesma guarda recusou comparações de escopo e materializações posteriores. A ocorrência está registrada no [trabalho Linux de #630](https://github.com/Misael-art/MISA_MT5-Extra-o-de-Dados/actions/runs/52141294956/job/161230672286). O limite do trabalho inclui o que o próprio processo já acumulou em telas e testes anteriores.

Na raiz do projeto, execute `python scripts/pytest_ci.py` no ambiente gerenciado. A coleta normal do pytest define a relação de módulos e as quantidades. A suíte executa em até quatro processos sucessivos, um de cada vez. Cada processo encerra antes da abertura do seguinte. Uma divergência por módulo, um lote com falha ou uma execução interrompida impedem sucesso. A cobertura dos mesmos três módulos é acumulada em arquivo privado e o limite de 60% é conferido no fim. Os testes dedicados de interface e a suíte PostgreSQL continuam independentes.

A separação não modifica o orçamento do aplicativo nem os valores explícitos de memória usados nos testes. Em uma sessão de pesquisa que alcance o limite configurado, confira o uso da memória e retome o plano salvo depois de obter margem. O registro de CI comprova a execução dos testes nas plataformas indicadas, sem provar capacidade para negociação.

## P3 · Leitura da qualidade histórica

Dois relatórios podem ter versões diferentes mesmo quando o formato do manifesto é o mesmo. A versão 1 da avaliação continua sendo a gravada pelo Plus. A versão 2 da linha operacional acrescenta a capacidade `executable_quotes`. O leitor considera a versão registrada dentro de `derivation.data_quality`, reconstitui o relatório a partir dos blocos e compara o conteúdo completo serializado de forma estável. Versão desconhecida, ausente ou de tipo incorreto, contagens trocadas e divergências de conteúdo impedem a abertura. A importação conserva o identificador de origem e mantém as duas revisões consultáveis.

Na avaliação v2, a origem dos ticks e a integridade das cotações são questões separadas. Só eventos com preços finitos e positivos podem formar pares. Um preço de venda ao comprador (ask) menor que o de compra ao vendedor (bid) invalida a capacidade. Negócios sem cotação ficam contados à parte. Uma cotação utilizável não prova que o período inteiro tenha ticks. A leitura de um histórico antigo tampouco recupera especificações, margem ou custos ausentes à época.

Execute `tests/test_plus_quality_versions.py` e a variante PostgreSQL para conferir as duas versões com e sem ticks, a identidade após a importação, as contagens e a recusa de adulteração mesmo com identificador recalculado. Para as telas, use as suítes de histórico, contratos e avisos financeiros.

## P3 · Campos do livro de operações

Um resultado pode ter sido gravado antes da inclusão de padrão de entrada no livro ou dos indicadores de uso de gradiente e stop móvel. Essas duas extensões estão documentadas nos commits `1740a637` e `68238720`. As tabelas de 22, 23 e 25 colunas foram usadas por versões distintas do produtor.

Ao abrir o livro ou consultar a trajetória, o Plus verifica primeiro a estrutura completa. Se a assinatura não coincidir, o modo de consulta reconhece apenas os dois acréscimos documentados. Todas as colunas posteriores ao registro precisam conter exclusivamente NULL nas operações daquela execução. Um zero, valor preenchido, texto vazio ou coluna inesperada impede essa leitura de compatibilidade. A assinatura do conteúdo original, o conjunto de dados vinculado, os eventos do produtor, os horários, os lados, os volumes, os preços e o resultado continuam sujeitos às mesmas verificações. Entre a leitura da trajetória e a exibição, o Plus confere também o conjunto completo das colunas atuais.

A tela indica quais campos ainda não existiam. Não se atribui à estratégia um padrão ou um tipo de gestão que ela não registrou. Essa compatibilidade vale apenas para consulta. A gravação, a reprodução para validação e a geração de candidatos continuam exigindo correspondência integral. Os parâmetros do instrumento e os custos precisam ser comprovados na época do ensaio.

Para repetir, use `tests/test_plus_ledger_versions.py` e as variantes de navegador e PostgreSQL. Os testes cobrem as duas ampliações da tabela, alterações de dados e de estrutura, preferência pela assinatura integral, manutenção do registro de origem e mudança durante uma consulta.

## P3 · Paginação e integridade na consulta do livro

Cada nova página do livro confere os lançamentos, a referência de origem e a trajetória. O resumo usa as métricas e os dados necessários para conferir o fator de lucro. A página inicial também lê o gráfico reduzido. As consultas de tela deixam as séries de avaliação completas para os caminhos próprios de auditoria e reprodução.

Para evitar a decodificação repetida, cada instância da API possui um leitor ligado à base. O leitor usa o mesmo limite do lote, de até quatro revisões e estimativa total de 32 MiB de quadros e manifestos decodificados. Os arquivos com ticks, livro de ofertas ou fatos de indicadores ficam fora da retenção. O leitor relê o manifesto e os blocos persistidos a cada uso e confere o conteúdo antes de aceitar uma revisão já decodificada. Os resultados e os pareceres permanecem fora do leitor.

Ao trocar de página, a tela compara a identificação da leitura, que inclui o ensaio, os parâmetros, as métricas, as operações e a trajetória. Se algum deles mudar, oculta o resumo e as ações anteriores. Use **Conferir livro novamente** para iniciar do começo e examinar os avisos. O identificador é um controle de consistência para a navegação. Não serve para aprovar um preset.

Reproduza com `tests/test_plus_book_reader.py` e as versões de navegador e PostgreSQL. Os casos conferem as colunas consultadas, a mudança de banco, a concorrência, a paginação e a detecção de alteração em bloco, referência, manifesto, trajetória e operação.

<a id="ciclo-ultra"></a>
## Ciclo de pesquisa do UltraPreset de 28/12/2026

### P0 · Conciliação por posição

O Tester da carteira registra divergência se faltarem operações ou se mudarem horário em milissegundos, volume, custos, líquido individual, pico ou sobreposição. A tela detalha as contagens. No teste de recuperação, um centavo a mais seguido de um a menos obtinha aceite indevido. Os seis casos de leitura passaram após a correção, inclusive troca de componentes do custo. Projeções continuam usando volumes individuais. Divergências de trajetória exigem novo passe controlado. Recibos históricos permanecem inalterados.

### P1 · Métodos do pacote

Em Compor Ultra, abra a ficha de cada rota. Nos grupos, a ficha descreve o primeiro gatilho. A composição confere estratégia, direção e parâmetros contra o pacote. O diário precisa trazer os sete campos de gestão finitos. Passaram 15 testes locais cobrindo os nove perfis, a composição e as falhas de leitura de regras. A qualificação nativa permanece por revisão e por método. As variantes exclusivas do Python, inclusive entradas sem adaptador, não são promovidas.

### P2 · Preparação automática

No livro, após a reserva, escolha **Preparar presets e compor toda a grade aprovada**. O serviço gera e reimporta cada revisão pendente, verifica os passes existentes, salva o Manual qualificado e monta catálogo e carteira com o teto indicado. A operação preserva revisões concluídas se houver interrupção. Participante sem prova deixa a carteira pendente. Confira a mensagem por execução e repita após o teste e replay autorizados em DEMO. A seleção manual continua separada. Dois testes com dados de ensaio cobrem retomada, escopo e repetição.

### P3 · Contribuição de cada condição

Use **Medir cada condição** na carteira. A cada retirada o estudo promove a próxima proposta observada do grupo na barra e recalcula admissões, margem e perdas. Guarda no máximo uma alternativa por barra e responsável. Uma condição sem precedência pode ter efeito zero por sobreposição. Em ensaio controlado, retirar a primeira proposta de −11 centavos liberou outra de 200. A contribuição individual foi −211 e a do grupo −11. Dois testes de reprodução e substituição passaram. Os livros individuais não contêm sinais suprimidos antes de um negócio.

### P4 · Redução supervisionada

**Gerar carteiras reduzidas** faz busca local por retirada. O serviço escolhe a condição com maior prejuízo marginal se a retirada não elevar queda realizada, margem ou risco máximo simultâneo. Empates consideram exposição, coincidência de entradas e correlação positiva entre líquidos diários. Dias sem saída em nenhuma rota ficam fora da correlação. Após cada retirada, o serviço reconstrói grupos e prioridades e reconfere os limites antes de salvar uma nova versão. Conserva ao menos dois responsáveis. Ao consumir o orçamento, retome pelo último plano. Os pesos de risco originais continuam vinculados aos passes individuais. O resultado é exploratório e pode não ser o ótimo global. Testes locais cobrem agrupamento após retirada do líder, preservação do original e correlações indefinidas.

### P5 · Janela prospectiva

Em **Teste conjunto do Ultra em DEMO**, registre antes da coleta uma janela de 30 a 730 dias no relógio da série, com fim exclusivo. Há dois dias civis de antecedência em UTC e um dia de espera depois do fim para acomodar o relógio do servidor. A reserva impede sobreposição no mesmo ativo e tempo desta base. Produza uma nova carteira com as mesmas regras, ordem, risco, custos e contrato no período registrado. No passe conferido, use **Avaliar reserva futura**. O primeiro resultado registrado consome a reserva, mesmo insuficiente. A avaliação de saldo usa dias observados, blocos móveis de cinco sessões, correção por número de reservas, atividade, direções, fator de lucro e queda realizada. Três testes sintéticos cobrem janela, insuficiência, reuso e recibo. O registro local não prova ineditismo externo nem concede aceite econômico. A avaliação também exige patrimônio medido pelo Expert e o cenário adverso descrito abaixo.

### P6 · Latência no Expert

O Expert acumula dois histogramas fixos, com classes de 10 µs por tick e 100 µs por virada de barra. O diário registra classes ocupadas ao final. A tela apresenta limites superiores de p50, p95 e p99 ao lado dos máximos e atrasos. A conferência exige contagens, extremos e duração acumulada compatíveis. Passaram três testes de leitura sintética, incluindo estouro, classes inválidas e ausência de ticks comuns. A nova instrumentação exige preparar outro pacote. Latências físicas só serão conhecidas após passe no Tester DEMO da composição qualificada.

### P7 · Monitoramento por condição

A seção **Monitoramento de pesquisa** recalcula o estado ao consultar as tentativas. Usa as janelas prospectivas encerradas em ordem cronológica. Uma janela sem avaliação, falha estatística ou líquido negativo suspende a classificação. A recuperação exige duas janelas seguidas com critérios satisfeitos e contribuição realizada positiva. Uma janela sem operação interrompe a sequência. Uma falha técnica na última tentativa também suspende a carteira. Esses critérios conservadores são de pesquisa e não enviam ordens nem mudam o Manual. Três testes verificam perda, ausência de avaliação, requalificação e identificação da condição no grupo.

### P8 · Repetição no Tester DEMO

Use **Comparar os dois últimos passes DEMO** depois de preparar e confirmar duas tentativas em sessões privadas distintas. As duas precisam de encerramento íntegro, posições simultâneas, medição de latência, mesma versão do terminal, fonte, pacote, fita, decisões, posições, negócios, medição do patrimônio e totais. A assinatura específica da tentativa muda o binário. Cada recibo mantém esse vínculo. A análise prospectiva exige o par e usa o mais recente. Uma tentativa interrompida só pode ser relida. Testes sintéticos verificam passe isolado, divergência dos negócios, tentativa mais recente pendente e consumo da reserva. Não houve teste em conta. A aceitação física ainda exige duas sessões autorizadas com os insumos qualificados.

### Conferência de gatilhos, custos e preenchimentos

O contrato `fill_reserves_v2` aplica comissão, taxas, swap e resultado na hora de cada negócio, incluindo saídas parciais. A admissão usa o risco do lote observado sob os tetos do participante e da carteira. Margem e risco originais ficam reservados até o fechamento. A validação confere cada preço em ticks, volume em passos, instante e valores em centavos. No grupo, a entrada deve estar ligada ao mesmo gatilho identificado no diário. Estudos antigos ficam preservados para consulta e exigem nova composição para usar este critério. A reserva recusa exposições já conhecidas no histórico local. As reduções registram origem e destino no histórico do protocolo.

A montagem artificial com 4.096 condições e nove responsáveis compilou com a instrumentação de latência no MetaEditor isolado via Wine em 42,92 s, com zero erros e avisos. O ensaio de compilação não executou o terminal. Os testes dirigidos reproduziram custos antecipados, retirada de condição, mudança de preço de um tick e troca indevida de gatilho.

### Patrimônio por tick e custos adversos

O Expert lê o patrimônio antes e depois das decisões por tick, inclusive após a liquidação final. Os dois passes devem concordar sobre a quantidade de amostras, o pico e a maior queda relativa registrada. Isso não mede cada oscilação entre as leituras. É necessário recompilar o pacote.

Para atender aos critérios prospectivos, a queda medida deve respeitar o limite do protocolo (20% por padrão). Tanto o saldo observado como o cenário adverso precisam passar. O cenário mantém as ordens e os volumes, adiciona um tick por preenchimento e agrava em 50% as comissões, taxas e swaps negativos. Cada acréscimo é arredondado para cima em centavos. Não se estima aqui o redimensionamento das ordens sob estresse.

Passaram 65 testes de catálogo, ciclo, auditoria e repetição, incluindo reprovação de saldos positivos e medições incompletas. A segunda compilação da montagem com 4.096 condições e nove responsáveis levou 45,73 s, sem erros nem avisos. O valor mede compilação, sem informação sobre a duração por tick no Tester.

<a id="homologacao-ultra"></a>
## Homologação do UltraPreset no Tester DEMO

### Homologação 1 · Elegibilidade, origem da fita e custos DEMO

Em 28/12/2026 a base local tinha sete validações EURUSD M1 recusadas, sem revisão de candidato apta a alimentar o Ultra. A tela do livro passa a informar a origem financeira e quantas revisões estão disponíveis. Uma cópia de ticks só entra no diagnóstico por `ultra_history.import_diagnostic`, em base isolada, com conferência de manifesto, blocos, sequência e preços. O importador não cria aprovações nem preenche a vigência passada do contrato.

Para EURUSD intradiário em USD no diagnóstico DEMO, a amostra de comissões por lote padrão (100 mil unidades) e por lado usa [Pepperstone Razor](https://pepperstone.com/en/trading/costs-and-fees) (a partir de US$ 3,50), [IC Raw Spread](https://www.icmarkets.com/global/en/trading-accounts/raw-spread-account) (US$ 3,50), [FP Markets Raw](https://www.fpmarkets.com/forex-spreads/) e [Tickmill Raw](https://www.tickmill.com/eu/trading/raw-account/) (US$ 3,00 cada), consultadas em 28/12/2026. A média simples é US$ 3,25 por lado e US$ 6,50 por lote completo. É uma hipótese restrita a esta amostra e a esse contrato. O spread vem do bid e ask. O cenário conserva o resultado nativo e só acrescenta comissão quando nenhum negócio da posição traz comissão ou taxa, com arredondamento em centavos por execução. Um segundo cenário desconta mais um tick adverso por execução, premissa de estresse escolhida à parte. Ambos mantêm o financiamento do Tester e os volumes executados. O saldo tem de fechar com o diário. Outros símbolos, contas ou janelas requerem outra calibração.

A conferência econômica segue exigindo contrato com vigência comprovada, custos e lançamentos conciliados, revisões qualificadas e avaliação fora da amostra. Uma cotação pública não substitui um extrato da corretora.

### Homologação 1 · Reserva em disco antes de criar o perfil privado

O ensaio no host Linux reproduziu uma interrupção anterior ao lançamento. O orçamento consultava o espaço livre de uma pasta ainda inexistente. A medição agora sobe ao primeiro ancestral existente apenas em caso de caminho ausente, repete a medição no destino nas gravações e preserva a recusa por erro de acesso. O conjunto de testes de orçamento, lançamento, diagnóstico e leitura nativa passou em 60 casos. Na base isolada, 24 blocos do dia 24/11/2026 renderam 207.540 ticks de EURUSD. A abertura do perfil de leitura confirmou MT5 build 6410 DEMO, hedging em USD e alavancagem 1 para 100. O campo de gráfico Bid é observação atual, ausente na captura antiga.

### Homologação 2 · Passe técnico isolado no Strategy Tester DEMO

A entrada Python `ultra_market_runner.diagnostic` exige consentimento, terminal DEMO hedging e uma fita de um único dia em base de QA. Ela passa por `prepare`, pela mesma sessão privada do Tester e pela verificação de fontes, configuração, binário, manifesto, recibo, HTML e diário. Não habilita ativação. O pacote traz `diagnostic_only`, não tem estudo econômico, não pode ser salvo como carteira de candidatos e termina em `insufficient` mesmo se o desempenho técnico for bom. Para repetir, importe a janela com `ultra_history.import_diagnostic`, confira as duas referências de lucro e margem no MT5, use o catálogo dos nove Experts de `ultra_catalog` e confirme cada passe separadamente, com a mesma janela e contagem. Preserve a base, os perfis privados e os diretórios de tentativas. Não publique dados de conta, binários, fita ou diário.

Primeiro passe real do software MT5 em Linux/Wine, EURUSD M5, 24/11/2026 no relógio bruto da série, modelo 4. Depósito de teste de US$ 100 mil, limite agregado de risco planejado de 1%, teto por estratégia de 0,5%. Nove perfis de referência mais 4.087 variações artificiais de BB RSI e Squeeze, pré-fixadas para medir carga. As 4.096 condições se agrupam em nove participantes, com uma intenção por participante e barra. Não representam 4.096 posições ou padrões vencedores.

Foram 288 barras, 207.540 ticks, 46 ordens e 46 negócios conciliados entre diário e HTML. Máximo de duas posições simultâneas. Líquido nativo de US$ 1.459,58, comissão estimada adicional de US$ 1.207,74, líquido ajustado de US$ 251,84 e perda de US$ 119,76 após o estresse. Maior queda intradiária do patrimônio de 2,43%. A prova estrita foi recusada por prazos excedidos e diferenças nos indicadores de alteração de 207.536 ticks. Os preços, horários e volumes coincidiram. A fita original não comprova vigência contratual, conversão de margem, financiamento ou horário histórico. Não atribuir expectativa futura ao resultado de um dia.

### Homologação 3 · Repetição e prazos por ciclo para 4.096 condições

Em duas sessões distintas com novas compilações, o mesmo plano, manifesto, pacote e código produziram 2.592 decisões por passe. `ultra_repeat.compare` confere os recibos, rejeita reutilização da mesma sessão e separa a igualdade da trajetória do atendimento aos limites. Coincidiram os sinais, a prioridade das condições, ordens, negócios, proteções, custos, margem e patrimônio. A margem livre mínima foi US$ 54.736,56. O HTML reportou 100% de ticks reais nos dois passes. A comparação binária identificou a diferença de bit `0x400` em 207.536 registros de ambos frente à captura. Todos os 207.540 registros foram comparados, incluindo empates de milissegundo. Não foi presumido que o bit seja irrelevante.

| Medida no Expert, por passe | Primeiro | Segundo |
|---|---:|---:|
| Aberturas de barra acima de 100 ms | 136 de 288 | 134 de 288 |
| Limite superior da mediana nas aberturas | 3,1 ms | 2,3 ms |
| Pior abertura | 13,499105 s | 12,988244 s |
| Demais ticks acima de 10 ms | 2 de 207.252 | 3 de 207.252 |
| Limites superiores p95 e p99 dos demais ticks | 230 e 450 µs | 240 e 400 µs |
| Pior ciclo dos demais ticks | 6,051676 s | 5,923152 s |

Os histogramas de abertura agrupam os tempos acima de 100 ms na última classe. Para p95 e p99 só permitem limitar pelo máximo. São tempos medidos no Expert em Linux/Wine no Tester, sem transporte até a corretora. A repetição no mesmo dia serve à conferência técnica. O desempenho não atende ao limite. Antes de ampliar a escala, medir separadamente custo de sinal, controle de risco, persistência das reservas e execução. Uma análise de CPU por trecho ainda é necessária para atribuir a causa.

### Homologação 4 · Reconexão, recusas e retomada sem relançar o Tester

A consulta de contratos passa a reconhecer séries de ticks com esquema compatível e sem tabela de barras. Após uma reconexão DEMO, a conta respondeu antes do primeiro bid e ask. A atualização aguarda até três segundos adicionais por lote por essas referências e preserva a observação anterior se uma referência antes disponível continuar ausente. O segundo perfil confirmou cotações e cálculos nativos de lucro e margem nos dois sentidos.

No primeiro passe a coleta foi interrompida de propósito depois do fechamento do terminal e antes da leitura. O estado seguiu de coleta a interrompido, voltou à coleta e encerrou sem qualificação. `recover_diagnostic` confere a assinatura e o perfil, exige ausência de operação ativa e relê os artefatos originais, sem compilar nem iniciar o Tester. O segundo passe usou outro identificador e outra sessão. Por passe, 156 intenções foram barradas por limite, quatro por margem, três pela abertura além do stop e uma por stop inválido na checagem. A causa desse stop requer análise. Os testes cobrem novo erro de leitura, estado desatualizado e adulteração de pacote.

Foram testados o MT5 no Wine, a reconexão entre perfis e a interrupção controlada de leitura. Faltam desligamento abrupto durante o processamento, queda de rede durante uma ordem no terminal e Windows físico. Nenhuma ordem foi enviada à conta.

### Homologação 5 · Níveis operacionais e atribuição nos nove perfis M5

A leitura independente de M5 pelo terminal forneceu 2.592 barras por perfil, incluindo aquecimento. Para cada abertura, `ultra_rolling.evaluate` confronta o diário com as 1.500 barras fechadas anteriores, sem incluir a barra aberta. Usa os nove adaptadores de referência, confere sinais direcionais e de saída, níveis nas entradas, regras, prioridades e escolhas de BB RSI e Squeeze. A primeira comparação identificou 19 diferenças de stop por passe no Stoch EMA9. O comparador lia a EMA bruta e o Expert já aplicava 50 pontos. A correção converte o deslocamento e o alvo parametrizado com o point do contrato, usando a regra do backtest. Preservamos as execuções originais. A releitura das duas sessões conciliou as 5.184 decisões sem tolerância adicional.

| Estratégia | Barras com sinal | Negócios | Com comissão em USD | Com estresse em USD |
|---|---:|---:|---:|---:|
| Donchian | 27 | 4 | 972,37 | 951,83 |
| EMA ATR | 5 | 0 | 0,00 | 0,00 |
| BB RSI | 23 | 10 | −36,58 | −131,76 |
| ORB | 1 | 2 | 609,12 | 603,62 |
| Squeeze | 8 | 0 | 0,00 | 0,00 |
| Stoch EMA9 | 19 | 2 | −3,88 | −19,38 |
| VWAP Bands | 0 | 0 | 0,00 | 0,00 |
| Madrid | 17 | 4 | 20,09 | −2,65 |
| HA HiLo | 204 | 24 | −1.309,28 | −1.521,42 |
| Carteira por passe | | 46 | **251,84** | **−119,76** |

O quadro atribui o resultado dos volumes efetivos a cada responsável, inclusive em saídas parciais. Os totais conferem com o livro. A contribuição negativa de HA HiLo merece investigação. Retirá-la mudaria as liberações de margem e as oportunidades das outras estratégias. Qualquer alteração exige novo passe conjunto e uma janela de validação intocada. As três estratégias sem negócios continuam sem amostra de preenchimento. O ensaio não cobre todas as variantes de ordens pendentes, liquidez e gestão de saídas.

O diário confirmou configurações diferentes na mesma carteira. BB RSI tinha limite de 10 barras e ORB previa saída no fim do dia. EMA ATR e Squeeze configuravam trailing de 3 e 2,5 ATR respectivamente, mas ficaram sem negócio nesse dia. A leitura da regra não prova a execução de uma saída quando nenhuma posição foi aberta.

### Homologação 6 · Reserva conjunta de duas janelas inéditas e estado da carteira

Na prévia, abra o livro de uma carteira qualificada, escolha **Teste conjunto do Ultra** e **Registrar validação futura**. O sistema sugere períodos editáveis de 90 dias, com início após o estudo e as reservas anteriores, respeitando a antecedência mínima de dois dias. É possível registrar uma única janela ou confirmar duas consecutivas na mesma transação. A sobreposição ou exposição prévia da segunda impede que a primeira seja gravada isoladamente. O monitor informa a fase e a data mínima para avaliação, um dia após o fim exclusivo. A requalificação ainda requer dois resultados consecutivos favoráveis com as mesmas regras e custos.

**Estado em 28/12/2026** · Nenhuma janela econômica registrada para a grade de carga. A reserva rejeita diagnóstico técnico. Faltam revisões elegíveis, qualificação econômica dos dados e observação futura. Não se pode reutilizar 24/11 como período inédito. O teste automatizado usa datas futuras sintéticas para conferir atomicidade, exposição, contagem e idempotência sem registrar nada na carteira do usuário.

**Verificações** · Em Linux com Python 3.12, uma execução por vez sob Fôlego, até 2.450 MiB adicionais estimados de RAM e 3.400 MiB de disco, com reservas de 4 GiB e 10 GiB. Os seis lotes finais tiveram 29 testes de homologação e contratos, 66 de ciclo e reprodução, 5 de navegador, 32 operacionais, 61 de recibos, agrupamento e carteira e 5 de PostgreSQL isolado. Total de 198 aprovações. O lote intermediário de orçamento e lançamento tem sobreposição e ficou fora da soma. O diagnóstico de desenvolvimento offline registrou 16 itens OK, dois avisos e zero falhas. O módulo opcional pandas-ta está ausente e o diagnóstico offline não sonda o terminal. As provas do MT5 foram executadas à parte. Os testes têm avisos de dependências. Windows físico, falhas em trânsito e latência com carteira economicamente qualificada seguem pendentes.

<a id="desempenho-ultra"></a>
## UltraPreset · revisão de desempenho, dados e recuperação

As seis etapas de homologação acima registram o ponto de partida. Os resultados atuais estão na comparação de dois novos passes da etapa 4 e na verificação de interrupção da etapa 5.

### Desempenho 1 · Compactação por barra com conferência de reservas

Em 28/12/2026, no Strategy Tester DEMO 6410 sob Wine, repetimos o mesmo dia de EURUSD M5 com a grade de 4.096 condições, nove participantes e 207.540 ticks. Uma leitura independente pelo terminal em 24 blocos de uma hora reproduziu integralmente o SHA-256 original. O primeiro passe otimizado repetiu os 46 negócios, os 2.592 sinais e todas as trilhas de decisão e execução anteriores. A coleta interrompida após o encerramento foi recuperada sem reenvio. Os 58 testes específicos passaram.

Só a cópia privada do guarda no Tester arquiva grupos inteiros já liquidados ou recusados antes da barra corrente. A intenção tem de pertencer à barra em processamento. O arquivo continua sendo lido sob trava. Reutilizar a projeção exige identidade, conteúdo integral, número de chaves e cada valor conferidos. O fechamento exige todos os IDs, sem duplicar ou perder uma reserva. Foram 39 arquivados e nove retidos, num total de 48. O recibo informa chamadas e tempos de leitura e escrita. Os arquivos de origem do HADOUKEN permanecem intactos.

O tempo acumulado dentro de OnTick caiu de 176,65 s para 17,78 s em relação ao primeiro passe anterior. As barras acima de 100 ms caíram de 136 para 30, com máximo de 1.751.606 µs. Um tick excedeu 10 ms, com 362.366 µs. A persistência consumiu 8,88 s em 487 chamadas. Esta medição intermediária ainda reprova latência e igualdade bruta da fita. Não equivale ao tempo de compilação nem ao tempo total da sessão.

### Fita 2 · Reconciliação das leituras da base, histórico e eventos

O ensaio de carga grava os eventos OnTick e, somente após a última decisão, relê [CopyTicksRange](https://www.mql5.com/en/docs/series/copyticksrange) em blocos horários, com limites inclusivos sem duplicar o próximo bloco. Reserva espaço para a terceira fita. A comparação exige o total da origem, o total declarado e o tamanho observado. As duas leituras têm identificadores e hashes próprios e entram no recibo. O tempo da releitura fica fora das decisões. Há também uma amostra do tempo em cada fase das gravações demoradas.

**Resultado de EURUSD M5, 24/11/2026, DEMO 6410** · A base e a nova consulta ao terminal coincidiram. No Tester, os 207.540 horários, preços e volumes coincidiram nas duas leituras. O bit `0x400` desapareceu em 207.536 eventos OnTick e nos 131.072 registros finais de CopyTicksRange, a partir do índice 76.468. A [descrição de MqlTick](https://www.mql5.com/en/docs/constants/structures/mqltick) não documenta esse bit. O corte observado é uma hipótese específica deste diagnóstico. Não há inferência sobre sua função nem regra geral para outros ativos ou builds.

A conferência `eurusd_demo_6410_flag400_v1` reproduz cada SHA do Tester partindo da base e reconstrói o SHA original em sentido inverso com o bit preservado na origem. Requer a direção exata, a região predeterminada e a igualdade de todos os outros bits. Qualquer diferença adicional invalida a conferência. A versão bruta permanece divergente e bloqueia promoção. Não se altera a fita, nem o aceite de replay. O campo `tick_audit.quotes_and_other_flags_exact` separa essa evidência do estado bruto. O passe manteve os 46 negócios. A releitura independente dos arquivos confirmou os dois caminhos. A suíte específica passou em 60 casos, incluindo corte errado, arquivos parciais, troca de flags, preços e volumes.

### Operação 3 · Stop conferido no lado de fechamento antes da reserva

Na abertura do dia a compra a 1,09055 propôs stop em 1,09013, acima do bid de 1,08995. A checagem da plataforma recusava a solicitação com 10016. O Expert de carteira passa a comparar o preço de proteção arredondado ao tick com o bid para compra e com o ask para venda, em pontos inteiros, respeitando o mínimo do ativo. Não afasta o stop. Confere a cotação antes de calcular o lote e mantém OrderCheck e o guardião no caminho das ordens admissíveis. Cada veto por spread requer uma evidência STOPCHECK compatível com a direção, a distância e zero tentativas, ordem e negócio.

No novo passe DEMO, houve uma recusa pelo bid e uma pelo ask. A primeira substituiu o erro 10016 e a outra passou a preceder um bloqueio por limite. Foram ainda 155 recusas por limite, quatro por margem e três por abertura além do stop. As 2.592 decisões, os 46 negócios, o caixa e a curva permaneceram iguais. A conferência reversível das leituras passou. A igualdade bruta e os prazos permaneceram reprovados. A suíte específica aprovou 70 casos.

### Desempenho 4 · Reutilização de gravações idênticas e dupla conferência DEMO

A cópia do guarda evita remontar o arquivo quando o conteúdo sob trava, a identidade e todos os valores continuam iguais após a compactação. A montagem usa memória pré-reservada e mantém a ordem, as conversões numéricas e os hashes. Uma falha invalida a projeção. Não se removeu a confirmação em disco, o arquivo pendente, a trava ou a reconciliação. A suíte específica aprovou 71 casos.

| Medição do Expert | Original 1 | Original 2 | Otimizado 1 | Otimizado 2 |
|---|---:|---:|---:|---:|
| Soma dos ciclos em segundos | 176,65 | 170,54 | 12,51 | 15,69 |
| Barras acima de 100 ms, de 288 | 136 | 134 | 24 | 25 |
| Máximo por barra em ms | 13.499,11 | 12.988,24 | 353,79 | 424,63 |
| Demais ticks acima de 10 ms, de 207.252 | 2 | 3 | 1 | 3 |
| Máximo nos demais ticks em ms | 6.051,68 | 5.923,15 | 186,60 | 1.620,93 |
| Limite superior do p99 dos demais ticks em µs | 450 | 400 | 350 | 420 |

A soma do tempo dentro dos ciclos caiu 91,9% na dupla. A comparação inclui a liquidação e exclui compilação, preparação e coleta. Os limites seguem reprovados. No último tick os dois perfis gastaram cerca de 165 ms gravando o diário. O pico de 1.620,93 ms ocorreu sem leitura nem escrita do diário naquele ciclo. A causa precisa de medição adicional. A confirmação síncrona não deve ser retirada para melhorar o número.

A dupla final usou dois perfis independentes do Strategy Tester DEMO, modelo 4, EURUSD M5 de 24/11/2026. Cada um produziu 207.540 ticks, 46 negócios, no máximo duas posições, 415.080 amostras de patrimônio e queda máxima de 2,43%. A leitura independente de M5 confirmou as 5.184 decisões dos dois passes. A carteira e as ordens repetiram a trajetória sem diferenças. Ambas as leituras internas confirmaram a projeção de flags em ambos os perfis. A aprovação estrita continua bloqueada por `deadline`, `tick_stream` e `history_stream`.

O resultado antes do ajuste foi de US$ 1.459,58. Com comissão adicional estimada de US$ 1.207,74 restaram US$ 251,84. O cenário com um tick adverso por preenchimento perdeu US$ 119,76. As 4.096 condições são uma carga artificial distribuída entre nove participantes. EMA ATR, Squeeze e VWAP não tiveram preenchimentos. Repetir o mesmo dia não gera validação econômica nem fundamenta descartar permanentemente uma estratégia.

### Recuperação 5 · Recusa de relatório incompleto durante o passe

O leitor recusa relatório ausente, vazio, substituído por link ou alterado após a execução. Ao recuperar uma tentativa que perdeu o processo enquanto testava, registra a interrupção antes de voltar à coleta. Os cinco testes de lançamento e recuperação passaram. A validação não chama o lançador outra vez.

Em um sexto passe privado da revisão, o cancelamento foi solicitado pelo mecanismo da sessão durante a execução do Strategy Tester DEMO, com 1.064.960 dos 10.792.080 bytes gravados (20.480 de 207.540 ticks). O processo do perfil foi encerrado, sem relatório. A releitura emitiu a mensagem de relatório incompleto, retornou ao estado interrompido e preservou o identificador da sessão e o SHA da fita parcial. Não gravou resultado nem recibo. Na dupla completa, o teste complementar de interromper a coleta depois do encerramento recuperou a prova original.

O ensaio cobre o cancelamento do perfil e a interrupção da coleta. Não houve desligamento físico, interrupção da rede do host nem envio de ordens a uma conta. Falha de rede com ordem em trânsito e Windows físico continuam sem homologação.

### Verificação 6 · Estado da prévia e limites da qualificação

**Verificações** · Em Linux, Python 3.12, com execução serial pelo Fôlego e medição de pressão, paginação, temperatura e capacidade, os seis lotes finais aprovaram 234 testes. Foram 53 de homologação, desempenho, recuperação e contratos, 66 de ciclo e reprodução, cinco no Brave, 32 operacionais, 73 de recibos, lançamento, grupos e carteira e cinco em PostgreSQL isolado. Os testes intermediários se sobrepõem e não entram na soma. Há avisos de dependências. O doctor de desenvolvimento offline registrou 16 itens OK, dois avisos e zero falhas. O módulo opcional pandas-ta está ausente e o diagnóstico offline não sonda o terminal. As execuções nativas foram feitas separadamente no MT5 build 6410 sob Wine. Os lotes reservaram até 2.450 MiB adicionais de RAM e 3.400 MiB de disco estimados, preservando 4 GiB de RAM e 10 GiB de disco.

Para reproduzir, use o roteiro de homologação acima, uma base de diagnóstico separada e a mesma data no relógio do servidor. Compare `performance.journal`, `native_ticks.history`, `tick_audit` e os registros `STOPCHECK` com os recibos dos dois perfis. Numa tentativa adicional, cancele somente a própria sessão enquanto a fita estiver incompleta. A coleta posterior deve recusar a ausência do relatório sem relançar o terminal. A retomada de uma coleta com todos os arquivos íntegros continua disponível.

**Aceite em aberto** · A carteira econômica depende de evidência histórica suficiente, revisões admissíveis e validação fora da amostra em períodos inéditos. A aprovação técnica requer eliminar os atrasos sem perder a persistência, comprovar equivalência bruta das fitas e validar os métodos ainda sem preenchimentos. Testes de falha em trânsito e Windows físico seguem separados. Nenhuma destas medições habilita uma conta.

<a id="gradientes-ultra"></a>
## Gradientes do UltraPreset no Strategy Tester DEMO

O controle de duas posições corresponde à versão de posição única por responsável. Os resultados seguintes medem outro plano, com seis métodos e limites por ciclo. A contagem de condições do catálogo não equivale à quantidade de estratégias, ordens ou operações simultâneas.

### Gradientes P0 · Ciclo por responsável e identidade operacional

O índice distingue regras de execução sobre o mesmo sinal. Uma condição simples conserva a regra de uma posição. Uma condição com Gradiente admite uma raiz e de uma a quatro adições. A reposição reserva ainda um retorno por adição, condicionado ao preenchimento correspondente. O máximo é nove tickets por ciclo. O agrupamento de sinais mantém separados contratos operacionais diferentes. Valores fracionários na contagem, pesos nulos, campos desconhecidos e dependências adulteradas são recusados.

O objetivo é medir vários tickets sob o mesmo identificador no Tester DEMO. O controle anterior é o passe de EURUSD M5 de 24/11 com 4.096 condições e pico de duas posições. A hipótese técnica exige entradas de níveis confirmadas por negócios distintos, saídas conciliadas e risco dentro do teto. O dia já visto não serve para selecionar vencedores.

Verificação local de contrato e agrupamento com 22 testes aprovados.

### Gradientes P1 · Seis regras de adição em MQL5

A biblioteca do Expert privado modela os seis Gradientes do simulador de mercado. Fixo e dinâmico acumulam contra o movimento. O direcional entra a favor e protege pela entrada anterior. O vetor utiliza pesos por nível e calcula o alvo coletivo pelo custo executado. O reancorado avança por passos inteiros do ATR congelado antes da primeira adição. A reposição exige o preenchimento a favor antes do retorno. Os gatilhos são virtuais por toque, seguidos de execução a mercado. O Gradiente harmônico à vista do calendário de aportes é outro produto, sem alavancagem, e não participa das seis grades de EURUSD.

Configuração e geometria só admitem Tester, DEMO e conta hedging. O componente não envia ordens. A ligação ao executor com os controles de risco depende das etapas seguintes.

Os 13 testes de contrato e geração passaram. A compilação conjunta depende da integração do P5.

### Gradientes P2 · Método vinculado à revisão do preset

A seleção por estratégia pode receber uma lista de métodos ou extensões já congeladas. Cada extensão vincula os parâmetros nativos, o pacote, a orientação, a fonte, o responsável técnico, a revisão, as regras e o risco em pontos-base. A soma de verificação identifica alterações e não certifica procedência ou retorno. O pacote de diagnóstico passa a guardar essa associação com uma identidade por método. Não há conversão automática de vencedor econômico, migração de .set antigos nem autorização de operação.

Passaram 23 casos de geração, reconstrução, adulteração e compatibilidade do diagnóstico. O gerador recusa exportar ciclos até receber a gestão integrada.

### Gradientes P3 · Dimensionamento do ciclo antes da raiz

O dimensionamento considera a perda ao stop com custos, o passo de lote e os pesos inteiros de todas as entradas possíveis, inclusive retornos. O cálculo em MQL5 consulta lucro e margem por nível antes de enviar a raiz. O orçamento vigente limita a quantidade e um nível além do stop ou do alvo impede a abertura. Saltos de preço ainda podem exceder a perda estimada.

Foram aprovados 22 testes. A reposição mostrou por que arredondar apenas o total é incorreto. No exemplo com cinco pernas, o próximo vetor custa 498,40 centavos antes de arredondar e 502 centavos com arredondamento conservador por perna, acima do limite de 500.

### Gradientes P4 · Posse de tickets e saída do conjunto

Cada nível registra o identificador permanente, ticket, direção, volume, preço e stop. A gestão verifica a posse antes de proteger ou fechar. O vetor acompanha um alvo coletivo virtual baseado na média ponderada executada, com stop físico em cada ticket. Quando uma perna sai, o ciclo cancela adições e encerra o restante por ticket. Não há repetição de entrada na mesma barra depois do encerramento. Uma posição desaparecida ou um retorno ambíguo impede prosseguir sem conciliação.

Os 23 testes do contrato e dos componentes passaram. A gestão não autoriza misturar redução parcial com grade. O catálogo de mercado deste diagnóstico não oferece essa combinação. Uma execução com volume parcial inesperado é falha, nunca confirmação integral.

### Gradientes P5 · Carteira conjunta no gerador do Tester

O gerador modifica somente a cópia de cada motor que recebeu um contrato de grade válido. Cada adição passa pela conferência da cotação, titularidade de ticket, conciliação, limites, intenção e executor protegido. O teto de posições utiliza o tamanho da grade. Os demais participantes mantêm a regra de uma posição e contam o risco e a margem das grades pendentes. O plano limita a perda prevista a 1% do saldo e exige margem bruta mais perda planejada até 80% do menor entre saldo e patrimônio. O pico é amostrado inclusive entre ações no mesmo tick.

A suíte local aprovou 81 casos. Na geração sem envio, 4.096 condições de nove estratégias formaram 14 responsáveis. O pacote contém 84 fontes e o documento tem 551.080 bytes. A fita importada tem 207.540 ticks. O controle recusou salvar esse ensaio como carteira qualificada.

### Gradientes P6 · Conferência por tick e por negócio

O auditor em Python recompõe a ordem dos níveis com a fita congelada, usando o índice do tick inclusive quando há horários iguais. Verifica o ATR de barras fechadas ou a distância fixa, lado, peso, cotação, média, alvo, proteção, retorno e os limites informados pelo Expert. Cruza cada entrada com o negócio e exige saída dos identificadores registrados. Compara o pico reconstituído com o observado e distingue os métodos na conferência dos sinais.

Passaram 49 testes locais, inclusive compra e venda nos seis métodos, eventos alterados e toques omitidos. A equivalência dos sinais e das grades tem escopo técnico. O controle de risco também depende das consultas de margem e lucro ao terminal. A dupla comparação exige o mesmo percurso e continua recusando promoção econômica.

### Gradientes P7 · Carga sintética e cenário reproduzível

O teste `tests/test_plus_ultra_gradient_load.py` utiliza 2, 12 e 32 responsáveis com alvos distintos, quatro adições e quatro reposições por ciclo. O auditor repetiu os picos de 18, 108 e 288 posições sintéticas, conciliou as saídas e detectou a troca de titular. A bateria local dos Gradientes aprovou 42 testes em 3,70 s. São números do auditor Python, sem promessa sobre latência ou capacidade do terminal.

Para reproduzir no serviço de diagnóstico, passe `gradients=ultra_diagnostic.gradient_selection()` a `ultra_market_runner.diagnostic`, com o recorte DEMO previamente importado, 4.096 condições e o mesmo contexto protegido. A seleção explícita associa os seis métodos a HA HiLo e o fixo a Donchian. São dois níveis com distância de 6 pontos ou 0,25 ATR, pesos 1/2/3 no vetor e unitários nas outras grades, alvo de 1,5 R e 5 pontos-base do saldo por ciclo. Os sete outros perfis permanecem simples. A geração repetiu o mesmo plano do P5.

### Gradientes P8 · Primeiro passe fechado e conferência dos stops

O primeiro piloto foi interrompido no tick 1.047 ao mover o stop do direcional. No bid 1,09035, subtrair 0,00001 em ponto flutuante produziu um valor menor do que 1,09034. A checagem local aceitava a distância com tolerância e o executor a recusava. O Expert e o auditor passaram a usar a expressão exata do executor. Se a distância ainda não permite a mudança, a proteção anterior continua ativa. A reserva só vira comprovante de entrada quando o negócio é confirmado. O piloto incompleto foi preservado fora das estatísticas.

Após 43 testes aprovados, o Strategy Tester DEMO 6410 sob Linux/Wine concluiu o dia de 24/11/2026 em EURUSD M5, modelo 4, com 207.540 ticks, 288 barras e depósito simulado de US$ 100 mil. O encerramento foi recuperado do perfil privado após interrupção controlada da coleta, sem reenviar ordens. As 1.604 ordens e os 1.604 negócios conferiram com o relatório e não restaram posições ou ordens pendentes. O pico observado e reconstituído foi de 24 posições, com até 20 de HA HiLo somadas as seis grades.

| Estratégia | Método | Ciclos | Adições incluindo retornos | Reposições | Pico por ciclo | Vetos de adição |
|---|---|---:|---:|---:|---:|---:|
| Donchian | Fixo | 8 | 16 | 0 | 3 | 0 |
| HA HiLo | Fixo | 31 | 57 | 0 | 3 | 0 |
| HA HiLo | Dinâmico | 31 | 53 | 0 | 3 | 0 |
| HA HiLo | Direcional | 131 | 158 | 0 | 3 | 2 |
| HA HiLo | Vetor | 31 | 58 | 0 | 3 | 0 |
| HA HiLo | Reancorado | 33 | 61 | 0 | 3 | 0 |
| HA HiLo | Reposição | 31 | 92 | 43 | 5 | 1 |

As 791 entradas de grade correspondem a 296 raízes e 495 adições. As outras 11 entradas vieram das estratégias simples. Os três vetos de adição foram por orçamento. Os 185 movimentos de proteção da grade foram registrados no direcional e no reancorado. O saldo bruto aumentou US$ 1.064,01. No cenário de comissão assumida de US$ 3,25 por lote por lado, a variação passou a −US$ 977,09. Com um tick adverso por preenchimento foi −US$ 1.604,21. A redução máxima de patrimônio observada no Tester foi de 1,8932%. Os custos históricos seguem sem comprovação.

### Gradientes P8 · Reconstrução das variantes pelo recibo

O serviço `ultra_gradient.replay_selection(db, config, attempt)` lê a tentativa e o recibo original, confere a integridade do plano e restaura as variantes na ordem gravada. O resultado serve como argumento `gradients` de um novo diagnóstico. O próximo pacote volta a verificar as referências nativas e os parâmetros congelados. As 44 verificações locais passaram.

O segundo perfil do Tester recebeu os métodos do recibo do primeiro passe completo. Antes da execução, o plano, o pacote e o manifesto coincidiram pelos três hashes. O histórico da tentativa que parou no piloto não foi usado como entrada.

### Gradientes P8 · Dupla conferência da trajetória e limites de desempenho

Os dois perfis DEMO executaram a mesma sequência de 802 entradas e 802 saídas. Não houve diferença de trajetória. A auditoria Python conferiu 4.032 decisões por passe, incluindo 2.592 cálculos de sinal e 1.440 reaproveitamentos por passe, sem divergência de sinais. Cada um conciliou 1.464 registros de reserva e gestão e 791 entradas de grade. A chave da comparação é `b75c115e6364c9d630fef0cd3399fb1b1b383dd1c9556605cab9ac0d9f00818c`. O estado formal é `insufficient`, com `same_trajectory=true` e `repeatable=false`.

| Medida | Passe 1 | Passe 2 |
|---|---:|---:|
| Tempo acumulado do Expert | 1.346,22 s | 1.360,36 s |
| Tempo em gravações do diário | 1.263,08 s | 1.274,44 s |
| Barras acima de 100 ms em 288 | 180 | 180 |
| Pior barra | 18,649 s | 18,810 s |
| Demais ticks acima de 10 ms em 207.252 | 392 | 393 |
| Pior tick fora da abertura de barra | 11,102 s | 10,973 s |

O diário representa cerca de 94% do tempo medido. O próximo trabalho de desempenho deve reduzir as 53.619 chamadas de persistência por passe, preservando a intenção antes de cada envio, a identificação por ticket e a recuperação após interrupção. O p99 não basta para qualificar essas execuções. Há atrasos concentrados em mutações de posições. A fita de eventos divergiu da original em 207.536 registros e o histórico interno em 131.072, pelo bit `0x400`. A projeção diagnóstica reconstruiu o hash da fita de origem nos dois caminhos, com cotações e demais campos preservados. Nenhum bit foi descartado na comparação de aceite.

| Resultado após comissão estimada por passe | USD |
|---|---:|
| Donchian fixo | +221,58 |
| HA HiLo fixo | −390,70 |
| HA HiLo dinâmico | −485,72 |
| HA HiLo direcional | −732,33 |
| HA HiLo vetor | −345,64 |
| HA HiLo reancorado | −523,15 |
| HA HiLo reposição | −304,28 |
| Outros participantes simples juntos | +1.583,15 |
| Carteira | **−977,09** |

A atribuição descreve os preenchimentos observados. Não estima o que aconteceria se um participante fosse retirado. EMA ATR, Squeeze e VWAP Bands não tiveram negócios. Há evidência de múltiplos tickets em dois sinais e sete combinações de sinal e método. A bancada recebe seleção explícita, sem painel novo no atalho, sem promoção de vencedor e sem negociação na conta. Para homologar a carteira ainda faltam igualdade bruta das fitas, prazos cumpridos, contrato e custos históricos demonstráveis e teste prospectivo em janela inédita. A execução do terminal em Windows nativo também está pendente.

**Verificações** · Em Linux e Python 3.12, sob Fôlego e em série, a bateria final no diretório compartilhado aprovou 279 casos, com 97 de diagnóstico e Gradientes, 66 de ciclo e arquivo, cinco de navegador, 33 de métodos operacionais, 73 de recibos e composição e cinco de PostgreSQL isolado. A bateria operacional enxergou também a pesquisa de AO/AC em curso. Essa mudança de catálogo e seus testes não fazem parte dos commits dos Gradientes. O diagnóstico de desenvolvimento offline retornou 16 itens OK, nenhum erro e avisos sobre pandas-ta ausente e integração nativa fora da sondagem offline. O ensaio do MT5 usou orçamento incremental de 2.450 MiB de RAM e 3.400 MiB de disco, preservando as reservas do host. Não houve envio de ordens à conta.

### Plano do comparativo de Experts por timeframe

O [plano de comparação](BACKTEST_MULTIEXPERT.md) registra o recorte de referência, as quatro abas, os detalhes operacionais por evento, a reconciliação por ciclo e os critérios de aceite. Esta etapa documenta o desenho. A integração e os ensaios têm registros próprios.

### Etapa 1 · Otimização do diário de reservas

A cópia privada do Tester compara os identificadores, o volume e o estado da reserva refletida após a segunda consulta da cadeia, da ordem e do snapshot. Na ausência de mudança dispensa a repetição da escrita. Em uma mutação, mescla as novas chaves com as anteriores ainda presentes, reutiliza apenas linhas com valor inalterado e mantém a confirmação física. O guarda de referência permanece intacto.

Conferência inicial da transformação no arquivo fixado, com ocorrência única dos pontos alterados e da releitura do arquivo pendente. Referência antes da mudança em EURUSD M5 de 24/11/2026 com 53.619 chamadas e 1.263 a 1.274 segundos na persistência. Ganho de velocidade e equivalência exigem nova medição no Tester. O host está ocupado e a publicação deste incremento de pesquisa preserva o trabalho até os testes.

### Etapa 2 · Conferência das flags por ordinal

Cada diagnóstico congela um byte por tick antes do passe e vincula a máscara ao manifesto. A reconstrução exige DEMO hedging no build 6410, EURUSD ou GBPUSD, perda unidirecional exclusiva do bit 0x400 e igualdade integral do hash reconstituído, em ordem, inclusive nos milissegundos repetidos. A prova da leitura do histórico é separada da entrega ao Expert. A saída conserva divergência bruta, sem promoção automática ou alteração de bytes do Tester.

Cobertura prevista em test_plus_ultra_tick_flags.py para perdas não contíguas, máscara trocada, build distinto e alterações de preço, tempo, volume e demais flags. A verificação integrada do incremento segue na fila do host.

### Etapa 3 · Diagnóstico por par, período e dia

O planejamento separa EURUSD e GBPUSD, M5, M15 e H1, em até 64 recortes de um dia. Cada célula requer lançamento próprio. A seleção vincula a base ao servidor e à ordem dos ticks antes de exportar. O período do aquecimento e o cálculo do passo ATR acompanham a célula escolhida. Os custos de GBPUSD são uma hipótese emprestada do cenário de EURUSD, somente em contrato equivalente em USD. Essa hipótese não comprova o custo histórico.

Testes adicionados para a matriz, para os períodos de aquecimento, para a assinatura local da fita e para alteração da máscara. A disponibilidade de um período na seleção não comprova um passe no terminal.

### Etapa 4 · Redução parcial do conjunto

Os seis Gradientes aceitam uma parcial opcional por ciclo em diagnóstico. O gatilho em milésimos do risco inicial usa o preço médio e deve anteceder o alvo explícito. Com pelo menos duas posições, confere a redução e a sobra mínimas em cada ticket, congela novas adições e registra os volumes. Um erro interrompe o ensaio e não representa uma operação atômica entre tickets. A auditoria exige que cada redução registrada corresponda a um negócio, à cotação e ao volume esperados.

Foram incluídos exemplos de compra e venda, fração inválida, falta e duplicação de comprovante. Uso restrito ao ensaio. A evidência do Tester ainda é necessária para confirmar a execução da nova regra.

### Etapa 5 · Comparativo e configuração dos Gradientes

Em Backtests, a seleção de dois Experts exibe a configuração separada do diagnóstico DEMO. A tela usa os parâmetros nativos padrão, seleção explícita dos Gradientes, pesos, risco, níveis, distância, alvo e parcial. A confirmação mostra a série e a lista de variantes. Um passe por dia e período, sem preencher a seleção com estratégias alheias. Até 64 resumos da sessão da tela ficam no seletor. Os recibos continuam no banco local.

O [plano de leitura](BACKTEST_MULTIEXPERT.md) detalha as métricas. Na reconstituição do recibo anterior de EURUSD M5, a validação do hash dos negócios e dos contadores das sete linhas precedeu a abertura do protótipo local. O recorte dos Gradientes contabilizou 52 vitórias, 244 perdas e zero neutros. Total nativo de −918,70 USD, com estimativa de custos −2.560,24 USD e sob estresse −3.064,44 USD. Cada quadro operacional fecha com o líquido de sua linha. O resultado exclui as posições simples do mesmo passe e não indica aprovação. A integração com o navegador e o novo Tester seguem em verificação.

### Etapa 6 · Triagem por custos e avaliação prospectiva

A aba Resultado sinaliza ausência de amostra, resultado não positivo, sensibilidade a custos e amostra curta antes de classificar qualquer variante para estudo futuro. Utiliza os limites do protocolo de estatística por pregão. A triagem de um dia não retira estratégias do portfólio. A exclusão altera a disputa por risco e precisaria de outro teste conjunto.

Na carteira formal, ao terminar ou recuperar um passe verificado, o serviço solicita automaticamente a avaliação prospectiva já existente. Permanecem as exigências de dois passes concordantes, janela inédita pré-registrada, evidência financeira, histórico imutável e cenário adverso. Uma reserva incompatível permanece pendente. Os Gradientes da bancada continuam restritos ao diagnóstico e não entram no livro econômico por essa via. Nenhum resultado desta etapa autoriza ativação.

### Conferência do comparativo e das seis etapas em Linux

Em 28/12/2026, Python 3.12, ambiente gerenciado, Fôlego em série com reserva de 4.096 MiB e temporários privados em disco. Passaram 103 testes de diagnóstico, journal, flags, períodos, ciclo, triagem e Gradientes, três de navegador em Brave e 139 de compatibilidade com o livro, carteiras, perfis nativos, composição, auditoria e reprodução. Total de 245 casos locais. O doctor de desenvolvimento informou 16 itens OK, nenhuma falha e dois avisos, ausência de pandas-ta e integração nativa fora da sondagem. Em verificação adicional no navegador, o relatório real de sete variantes abriu as quatro abas, ordenou por pico e detalhou entradas e saídas sem ampliar a página em largura de celular.

Os dois recibos históricos anteriores à otimização permitiram testar a reconstrução retrospectiva da máscara. Em cada um, foram recompostos 207.536 bits da entrega ao Expert e 131.072 da leitura interna em 207.540 ticks. Os dois caminhos recuperaram o hash de origem. A divergência bruta continua registrada. Esta leitura posterior não testa a captura preventiva em um novo terminal. A montagem sem compilação de sete variantes com parcial concluiu em M5, M15 e H1, com 59 arquivos de fonte por pacote. Esses resultados não medem a velocidade do novo Expert.

[Disponibilidade por caminho de execução](BACKTEST_MULTIEXPERT.md#por-que-aparecem-três-ou-seis-gradientes).
