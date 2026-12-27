# MT5 Plus · integridade da pesquisa

A prévia executa simulações locais. A validação de uma regra e a habilitação de negociação têm processos separados. Nenhum botão deste fluxo envia ordens, conecta uma conta por conta própria ou libera negociação.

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
