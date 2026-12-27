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
