# Backtests · Comparativo de Experts

## Abertura e navegação

Ao selecionar dois ou mais Experts, mostrar a comparação logo abaixo da seleção e preservar a opção de rodar o lote comum. O usuário escolhe ativo, timeframe e dia. O nome do recorte permanece visível ao trocar de aba. Cada execução identifica ambiente, origem da fita, moeda, política de custos e revisão do preset. As telas de configuração e de resultados têm funções distintas. A seleção sozinha nunca inicia o Tester.

Exibir somente resultados do mesmo passe. Se faltarem ticks, histórico de aquecimento, compatibilidade nativa ou identificação do método, indicar a causa na linha correspondente. Uma execução incompleta não entra nos totais. Se o relatório incluir apenas os Gradientes, identificar o recorte e deixar as estratégias simples fora do total.

## Organização

| Região | Conteúdo |
| --- | --- |
| Cabeçalho | Ativo, timeframe, data no relógio da série, DEMO, custos e avisos da fita |
| Resumo | Ciclos, vitórias, perdas, adições, pico de posições em um ciclo e líquido na moeda da conta |
| Visão geral | Estratégia, Gradiente, ciclos, adições, pico por ciclo, vitórias, perdas, neutras, líquido, fator de lucro e queda máxima |
| Resultado | Acerto, ganho médio, perda média, fator de lucro, valor observado no Tester, líquido estimado e cenário adverso |
| Duração | Média de todos os ciclos, média dos vencedores e dos perdedores, em hh:mm:ss |
| Exposição e risco | Pico simultâneo por ciclo, maior compra e venda em lotes com sinal, extremos flutuantes e drawdown máximo |
| Linha aberta | Dois quadros independentes com tipo de entrada e de saída, quantidade, eventos positivos e negativos e resultado líquido por método |

Cabeçalho e primeira coluna fixos, ordenação numérica, algarismos de largura uniforme. No celular, priorizar as abas e permitir rolagem horizontal dentro da tabela. Usar azul para a seleção, verde e sinal de mais para ganhos, coral e sinal de menos para perdas, âmbar para o maior pico. Cor não indica aprovação. Manter nomes, sinais, rótulos, foco visível e navegação por teclado.

## Regras contábeis

- A chave de comparação contém execução, ativo, timeframe, responsável e revisão do preset. Não fundir variantes de uma estratégia. Não somar drawdowns, fatores de lucro ou picos de estratégias distintas.
- Um ciclo começa na primeira execução e termina na liquidação total. Adições incluem reposições. Uma parcial reduz volume e não cria vitória, perda ou ciclo adicional. Pico é a maior quantidade de posições simultâneas do ciclo. Nas grades atuais todas as pernas permanecem abertas até a liquidação, inclusive depois de uma redução proporcional.
- Classificar ciclos pelo líquido após custos em centavos. Vitórias + perdas + neutras = ciclos. Tempos usam o relógio da série e incluem os neutros na média geral. Grupo sem amostra exibe traço. Fator de lucro é a soma dos ciclos positivos dividida pelo módulo da soma dos negativos. Com ganhos e nenhuma perda, mostrar ∞.
- Atribuir cada entrada ao tipo inicial, adição a favor, adição contra ou reposição e ao lado da negociação. Atribuir cada saída ao evento efetivo, como parcial, stop, alvo ou liquidação do conjunto. Usar negócios executados. Somente contar uma vez as despesas da entrada, rateando-as pelas saídas por volume e ajustando o resíduo na última saída. Cada quadro fecha com o líquido da linha. Somar os dois duplicaria o resultado.
- Separar exposição nominal em lotes de resultado flutuante. Para os extremos flutuantes, considerar posições ainda abertas a Bid na compra e Ask na venda. A queda máxima monetária da variante considera o maior recuo desde um topo da curva realizada mais flutuante, em ordem de ticks, incluindo o saldo após zerar. A curva conjunta da carteira exige reconstrução conjunta.
- A comissão aproximada só complementa posições sem cobrança informada. Manter o extrato nativo e o cenário adverso separados. Nunca promover um ensaio de carga a carteira aprovada.

## Critérios de aceite

A reprodução histórica de EURUSD M5 de 24/11/2026 deve manter as sete linhas abaixo. A soma é de 296 ciclos e 495 adições. O pico de cinco pertence à Reposição. O máximo simultâneo de toda a carteira no ensaio foi 24 e não entra nessa coluna.

| Estratégia | Gradiente | Ciclos | Adições | Pico por ciclo |
| --- | --- | ---: | ---: | ---: |
| Donchian | Fixo | 8 | 16 | 3 |
| HA HiLo | Fixo | 31 | 57 | 3 |
| HA HiLo | Dinâmico ATR | 31 | 53 | 3 |
| HA HiLo | Direcional | 131 | 158 | 3 |
| HA HiLo | Vetor | 31 | 58 | 3 |
| HA HiLo | Reancorado | 33 | 61 | 3 |
| HA HiLo | Reposição | 31 | 92 | 5 |

Conferir também uma grade vazia, um ciclo neutro, uma venda, ausência de perdas, parcial com centavos residuais, custos já cobrados, ticks com horários iguais, troca de timeframe e operação por teclado. Um segundo passe deve manter sua própria evidência e nunca reescrever a referência histórica.

## Por que aparecem três ou seis Gradientes

| Caminho | Fixo, Dinâmico ATR e Direcional | Vetor, Reancorado e Reposição | O que o resultado mede |
| --- | --- | --- | --- |
| Livro e comparador do Plus | Sim, se a referência for reproduzível | Ausentes | Reaplica hipóteses às mesmas entradas. Sem margem conjunta, parcial ou prazo nesse percurso |
| Mesa do simulador de mercado | Sim | Sim | Reproduz intenções e preenchimentos em unidades SIM. Não envia ordens à conta |
| Lote Python comum | Fora do catálogo de variações do lote | Fora do catálogo de variações do lote | Reexecuta as estratégias com as alternativas admitidas para o lote |
| Comparativo multi-Expert desta revisão | Configuráveis | Configuráveis | Solicita um passe separado do Ultra no Strategy Tester DEMO, em hedging, com ticks locais e confirmação explícita |
| Expert de diagnóstico em gráfico DEMO ou REAL fora do Tester | Bloqueado | Bloqueado | O Expert recusa a inicialização e não negocia |

O [registro do comparador](../mt5_extracao/trade_analytics/execution/modes.py) define os três primeiros. Seu [motor](../mt5_extracao/trade_analytics/execution/engine.py) avança níveis com um fator de volume. A [mesa SIM](../mt5_extracao/api/market_simulation.py) constrói sobre essas regras um vetor de quantidades com alvo pelo preço médio, uma mudança de âncora e proteção antes da primeira adição e uma reposição que depende do preenchimento anterior. Por exemplo, duas adições com reposição podem manter cinco posições simultâneas, pois cada uma pode habilitar uma nova entrada. O [lote](../mt5_extracao/robots/operational.py) identifica essas comparações como estudo no livro.

O [contrato do Ultra](../mt5_extracao/composition/ultra_gradients.py) define seis variantes. O [Expert](../mt5_extracao/robots/templates/UltraMarketPortfolio.mq5.tmpl) verifica o contexto do Tester e a conta. O ensaio histórico anterior comprovou abertura simultânea nas seis variantes em HA HiLo e no Fixo em Donchian. Esse resultado não comprova equivalência universal entre os motores.

Para oferecer os seis no comparador comum, falta representar os pesos, os movimentos da âncora e as dependências das reposições no motor que lê o livro. É preciso preservar a ordem das decisões e dos preenchimentos nas barras ambíguas, tratar custos, margem e interações com as saídas e conferir os mesmos ciclos contra a fita e os tickets. Para negociar fora do Tester ainda falta um executor operacional homologado com reconciliação após falhas, limites de carteira, tratamento de rejeições e validação prospectiva separada. Retirar o bloqueio do Expert de pesquisa não implementa esses controles.
