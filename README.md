# Pedidos Saga | Microsserviços orientados a eventos

[English version](README.en.md) · [Evidências e testes](docs/VALIDACAO.md)

Sistema distribuído de processamento de pedidos com **Java 17, Spring Boot, Apache Kafka e Saga Pattern por orquestração**. O fluxo coordena validação de produtos, pagamento e estoque em serviços independentes, utilizando eventos assíncronos e operações compensatórias quando uma etapa falha.

## Destaques técnicos

- Cinco microsserviços, onze tópicos da aplicação e cinco grupos de consumidores Kafka.
- Persistência independente: MongoDB para pedidos e eventos; PostgreSQL para produtos, pagamentos e estoque.
- Correlação por `transactionId` e `orderId`, com histórico das etapas e resultado final consultável por API REST.
- Compensação em ordem inversa, incluindo restauração de estoque após falha parcial.
- Ambiente Docker Compose com credenciais externalizadas, volumes persistentes e portas publicadas apenas no localhost.
- Pipeline Python/Gradle Wrapper para build integral ou seletivo de aplicações e imagens.

## Arquitetura

```mermaid
flowchart LR
    Client[Cliente REST] --> O[Order Service]
    O --> M[(MongoDB)]
    O -->|start-saga| K{{Apache Kafka}}
    K <--> S[Orchestrator Service]
    K <--> P[Product Validation Service]
    K <--> Pay[Payment Service]
    K <--> I[Inventory Service]
    P --> PD[(PostgreSQL produtos)]
    Pay --> PY[(PostgreSQL pagamentos)]
    I --> ID[(PostgreSQL estoque)]
    K -->|notify-ending| O
    K -.-> R[Redpanda Console]
```

| Serviço | Responsabilidade | Porta local | Persistência |
|---|---|---:|---|
| `order-service` | Receber pedidos, iniciar a Saga e consultar eventos | 3000 | MongoDB 7.0 |
| `orchestrator-service` | Coordenar etapas e compensações | 9080 | Sem banco dedicado no Compose |
| `product-validation-service` | Validar produtos | 8090 | PostgreSQL 16 |
| `payment-service` | Processar e compensar pagamentos no fluxo | 8091 | PostgreSQL 16 |
| `inventory-service` | Atualizar e restaurar estoque | 8092 | PostgreSQL 16 |

### Fluxo de sucesso e compensação

```mermaid
sequenceDiagram
    participant O as Order Service
    participant S as Orchestrator
    participant P as Product Validation
    participant A as Payment
    participant I as Inventory
    O->>S: start-saga
    S->>P: product-validation-success
    P-->>S: orchestrator (SUCCESS)
    S->>A: payment-success
    A-->>S: orchestrator (SUCCESS)
    S->>I: inventory-success
    alt Estoque disponível
        I-->>S: orchestrator (SUCCESS)
        S->>S: finish-success
        S-->>O: notify-ending (SUCCESS)
    else Falha no estoque
        I-->>S: orchestrator (ROLLBACK_PENDING)
        S->>I: inventory-fail
        I-->>S: orchestrator (FAIL)
        S->>A: payment-fail
        A-->>S: orchestrator (FAIL)
        S->>P: product-validation-fail
        P-->>S: orchestrator (FAIL)
        S->>S: finish-fail
        S-->>O: notify-ending (FAIL)
    end
```

As setas representam mensagens assíncronas via Kafka, não chamadas HTTP entre serviços. Os tópicos `*-success` e `*-fail` são comandos de execução e compensação; o resultado de cada etapa é retornado ao orquestrador. A Saga utiliza transações locais e compensações, não uma única transação ACID distribuída.

## Tecnologias

Java 17 · Spring Boot 3.1.2 · Spring Kafka 3.0.9 · Apache Kafka 2.3.0 · ZooKeeper · Spring Data JPA · Hibernate 6.2.6.Final · Spring Data MongoDB · PostgreSQL 16 · MongoDB 7.0 · Spring Web · Springdoc OpenAPI 2.0.4 (Order Service) · Gradle Wrapper · Lombok · Docker Compose · Redpanda Console 3.15.0 · Python.

## Executar localmente

Pré-requisitos: JDK 17 (com `javac`), Python 3.10+, Docker com Compose v2 e acesso aos registries e repositórios de dependências para o build. Use o diretório raiz do repositório, onde estão `build.py` e `docker-compose.yml`. No Windows, `py -3` pode substituir `python`; no Linux/macOS, use `python3` se necessário.

```sh
python scripts/configurar_local.py
python build.py --check-only
python build.py --clean --build-only
```

O configurador gera `.env` e o volume Kafka, sem imprimir senhas. Em uma instalação existente, preserva a configuração compatível. Não publique `.env` nem reutilize volumes de outros projetos.

Inicie primeiro a infraestrutura:

```sh
docker compose up -d --no-build order-db product-db payment-db inventory-db kafka redpanda-console
docker compose ps
```

Confirme que os bancos e o broker estão prontos para conexões (não apenas que os containers estão ativos). Em seguida, inicie as aplicações:

```sh
docker compose up -d --no-build --no-deps order-service orchestrator-service product-validation-service payment-service inventory-service
docker compose logs --tail=100 order-service orchestrator-service product-validation-service payment-service inventory-service
```

Aguarde a conclusão das cinco inicializações e das atribuições de partições antes de enviar pedidos. A inicialização simultânea pode levar alguns minutos, dependendo da máquina.

| Interface | Endereço local |
|---|---|
| API de pedidos | http://localhost:3000 |
| OpenAPI (Springdoc, caminho padrão) | http://localhost:3000/swagger-ui/index.html |
| Redpanda Console | http://localhost:9081 |
| Kafka externo | localhost:9092 |

O broker interno é `kafka:29092`. As demais portas de banco publicadas são 27017 (MongoDB), 15434 (produtos), 5433 (pagamentos) e 5434 (estoque). Os nomes dos containers e as portas são fixos; evite conflitos com outras instalações.

Build seletivo, sem reiniciar aplicações:

```sh
python build.py --build-only order-service
```

Para interromper o ambiente mantendo os volumes:

```sh
docker compose stop
```

## API REST

| Método | Rota | Finalidade |
|---|---|---|
| POST | `/orders` | Iniciar processamento assíncrono |
| GET | `/events?orderId=<id>` | Consultar evento por pedido |
| GET | `/events?transactionId=<id>` | Consultar evento por transação |
| GET | `/events/all` | Listar eventos |

Exemplo de corpo JSON para `POST /orders`:

```json
{
  "products": [
    { "product": { "code": "MUSIC", "unitValue": 50 }, "quantity": 1 }
  ]
}
```

A resposta inicial contém o identificador do pedido. Consulte o evento até a conclusão da Saga. O estoque inicial de uma instalação nova contém BOOKS (2), COMIC_BOOKS (4), MOVIES (5) e MUSIC (9).

## Evidências de validação

Em 14/12/2026, os mesmos nove cenários foram aprovados em três execuções: manual (9/9), regressão automatizada (9/9) e instalação isolada com bancos vazios (9/9). São **27 verificações aprovadas**, não 27 cenários distintos. A instalação isolada reutilizou imagens compiladas. O teste de reinicialização preservou integralmente 24 eventos e o estoque existente.

| Cenário | Resultado esperado |
|---|---|
| TC01 · Pedido com um produto | SUCCESS |
| TC02 · Pedido com múltiplos produtos | SUCCESS |
| TC03 · Produto inexistente | FAIL |
| TC04 · Valor zero | FAIL |
| TC05 · Estoque insuficiente | FAIL com compensação |
| TC06 · Atualização parcial de estoque | FAIL com compensação e estoque restaurado |
| TC07 · Lista vazia | FAIL |
| TC08 · Consulta por transação | Evento idêntico à consulta por pedido |
| TC09 · Consulta coletiva | Sete novos eventos: 2 SUCCESS, 5 FAIL |

![Tópicos Kafka](docs/evidence/redpanda/02-kafka-topics.png)

![Consumidores Kafka](docs/evidence/redpanda/03-consumer-groups.png)

![Compensação no Kafka](docs/evidence/redpanda/07-finish-fail.png)

[Ver detalhes, resultados e evidências completas](docs/VALIDACAO.md).

## Escopo técnico

A configuração é local, com broker único, comunicação Kafka PLAINTEXT e persistência relacional `ddl-auto: update`. Em um ambiente distribuído de produção, políticas de autenticação, TLS, migrações versionadas e estratégias de disponibilidade precisam ser definidas conforme os requisitos. As validações realizadas não medem carga, tolerância a falhas do broker, entrega exactly-once nem cobertura unitária.

