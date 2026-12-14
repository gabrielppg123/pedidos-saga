# Validação técnica / Technical validation

[Português](../README.md) · [English](../README.en.md)

## Resultados / Results — 2026-12-14

| Execução / Run | Resultado / Result | Evidência / Evidence |
|---|---|---|
| Manual / Manual | 9/9 | [TC09 summary](evidence/TC09-resumo.txt) |
| Regressão / Regression | 9/9 | [Summary JSON](evidence/regression/20261214-191252-346631/resumo.json) |
| Instalação isolada / Fresh isolated installation | 9/9 | [Installation report](evidence/fresh-installation/20261214-192702-450169/installation-summary.json) · [Summary JSON](evidence/fresh-installation/20261214-192702-450169/resumo.json) |
| Reinicialização / Restart | 24/24 eventos idênticos / identical events; estoque inalterado / unchanged inventory | Comparação da API e consulta SQL / API comparison and SQL query |

Cada execução funcional cobre sete pedidos (dois bem-sucedidos e cinco rejeitados) e duas verificações de consulta. A regressão compara status, histórico ordenado, identificadores de correlação, valores, quantidades e estoque persistido. A instalação isolada reutiliza as imagens compiladas, gera credenciais novas e inicializa volumes vazios. Não representa um teste de clone e build completos em outra máquina.

Each functional run covers seven orders (two successful and five rejected) plus two query checks. Regression checks statuses, ordered history, correlation identifiers, amounts, quantities and persisted stock. The isolated run uses existing images, new credentials and empty volumes. It does not establish a complete clone-and-build on another host.

## Cenários / Scenarios

| ID | Cenário / Scenario | Status | Evidência original / Original evidence |
|---|---|---|---|
| TC01 | Um produto / Single product | SUCCESS | [Event](evidence/TC01-evento.json) |
| TC02 | Múltiplos produtos / Multiple products | SUCCESS | [Event](evidence/TC02-evento.json) |
| TC03 | Produto inexistente / Unknown product | FAIL | [Event](evidence/TC03-evento.json) |
| TC04 | Valor zero / Zero amount | FAIL | [Event](evidence/TC04-evento.json) |
| TC05 | Estoque insuficiente / Insufficient stock | FAIL | [Event](evidence/TC05-evento.json) · [Stock](evidence/TC05-estoque.txt) |
| TC06 | Falha parcial / Partial failure | FAIL | [Event](evidence/TC06-evento.json) · [Before](evidence/TC06-estoque-antes.txt) · [After](evidence/TC06-estoque-depois.txt) · [Restoration](evidence/TC06-restauracao.txt) |
| TC07 | Lista vazia / Empty list | FAIL | [Event](evidence/TC07-evento.json) |
| TC08 | Consulta por transação / Transaction lookup | PASS | [Result](evidence/TC08-consulta.json) |
| TC09 | Consulta coletiva / Event list | PASS | [Results](evidence/TC09-eventos.json) |

### Compensação / Compensation — TC06

O pedido solicita uma unidade MUSIC e 100 unidades COMIC_BOOKS, com valor total de 3050 e 101 itens. A falha de estoque aciona `ROLLBACK_PENDING` e compensações na ordem Inventory → Payment → Product Validation. A Saga termina em `FAIL`; a consulta direta ao PostgreSQL confirma que o estoque antes e depois é idêntico.

The order requests one MUSIC unit and 100 COMIC_BOOKS units, for a total amount of 3050 and 101 items. Inventory failure triggers `ROLLBACK_PENDING` followed by compensations in reverse order: Inventory → Payment → Product Validation. The Saga finishes with `FAIL`; direct PostgreSQL queries confirm matching stock snapshots.

| Produto / Product | Antes / Before | Depois / After |
|---|---:|---:|
| BOOKS | 2 | 2 |
| COMIC_BOOKS | 3 | 3 |
| MOVIES | 5 | 5 |
| MUSIC | 7 | 7 |

## Kafka — evidências / evidence

| Captura / Screenshot | Exportação / Export |
|---|---|
| [01 · Overview](evidence/redpanda/01-kafka-overview.png) | — |
| [02 · Topics](evidence/redpanda/02-kafka-topics.png) | — |
| [03 · Consumer groups](evidence/redpanda/03-consumer-groups.png) | — |
| [04 · start-saga](evidence/redpanda/04-start-saga.png) | — |
| [05 · orchestrator](evidence/redpanda/05-orchestrator.png) | [JSON](evidence/redpanda/05-orchestrator.json) |
| [06 · finish-success](evidence/redpanda/06-finish-success.png) | [JSON](evidence/redpanda/06-finish-success.json) |
| [07 · finish-fail](evidence/redpanda/07-finish-fail.png) | [JSON](evidence/redpanda/07-finish-fail.json) |
| [08 · notify-ending](evidence/redpanda/08-notify-ending.png) | [JSON](evidence/redpanda/08-notify-ending.json) |

A captura dos grupos mostra cinco grupos e lag zero naquele momento. As exportações registram mensagens e histórico de execução, não garantias de entrega exactly-once.

The consumer-group capture shows five groups with zero lag at capture time. Exports document messages and execution history, not exactly-once delivery guarantees.

## Reproduzir / Reproduce

Execute a partir da raiz do repositório com todas as aplicações prontas, sem outros produtores ativos. O script cria pedidos reais no ambiente local, grava eventos e consome duas unidades MUSIC e uma COMIC_BOOKS; exige estoque suficiente. Não execute contra um ambiente que precise permanecer inalterado. Em caso de falha, revise as evidências antes de repetir.

Run from the repository root with all applications ready and no concurrent producers. The script creates actual local orders and events, consuming two MUSIC units and one COMIC_BOOKS unit; adequate inventory is required. Do not run against data that must remain unchanged. Review partial evidence before retrying a failure.

```sh
python scripts/regressao_saga.py
```

Para o teste isolado, compile previamente as cinco imagens e pare normalmente o projeto original após confirmar que não há pedidos em trânsito. O script utiliza nomes, portas e volumes temporários; em caso de falha, pode deixar recursos isolados para diagnóstico. Não use comandos globais de limpeza de volumes.

For isolated validation, build all five images beforehand and stop the original project normally after confirming that no orders are in flight. The script uses temporary names, ports and volumes; on failure, isolated resources may remain for diagnostics. Do not use global volume cleanup commands.

```sh
docker compose stop
python scripts/validar_instalacao_saga.py
docker compose start
```

Reinicie o original após a conclusão bem-sucedida do teste. As evidências são armazenadas em subdiretórios com timestamp em `docs/evidence/`. A suíte utiliza Python e API REST com consulta SQL direta; não equivale à execução dos testes JUnit declarados nos arquivos Gradle.

Restart the original environment after a successful run. Evidence is stored in timestamped subdirectories under `docs/evidence/`. The suite uses Python, REST and direct SQL queries; it is not a run of the JUnit tests declared in Gradle.
