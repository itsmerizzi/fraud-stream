# fraud-stream

## 1. Objetivo

Projeto pessoal de aprendizado e portfólio: detecção de fraude em streaming, em Go com Kafka, para praticar filas, processamento assíncrono e carga alta. Não há meta fixa de volume: o objetivo é medir o máximo que o sistema aguenta e achar o gargalo. Roda localmente com Docker; nada pago na nuvem.

## 2. Desenho

- **Gerador de transações**: producer com taxa ajustável e padrões de fraude injetados; escreve no tópico `transactions`, com o ID do cartão como chave.
- **Motor de regras**: consumer group com estado por cartão (velocidade, valor versus média, viagem impossível); escreve no tópico `decisions` com exactly-once (transações Kafka).
- **Fila de investigação**: casos suspeitos vão para uma fila assíncrona com workers lentos (backpressure, retry com backoff, DLQ).
- **Postgres**: decisões gravadas em lote.
- **Observabilidade**: Prometheus + Grafana mostram vazão, lag por partição e p99.
- **Testes de estresse**: achar o máximo, escalar partições e consumers, matar um consumer no meio da execução e provar que nada se perde nem é decidido duas vezes.

Tecnologia: Go com franz-go (`github.com/twmb/franz-go`); estado em memória por partição (a fase 2 o perde no rebalance; uma fase posterior o restaura de um tópico changelog); Kafka em modo KRaft (sem Zookeeper), 1 broker agora e 3 depois.

## 3. Fases

0. **Esqueleto.** Pronto quando: `docker compose up -d` sobe o Kafka saudável, `make topics` lista os tópicos e `make test` passa.
1. **Gerador de transações.** Pronto quando: o gerador publica em `transactions` numa taxa ajustável, com padrões de fraude injetados, e as mensagens aparecem na UI do Kafka.
2. **Motor de regras v1.** Pronto quando: um consumer group com estado em memória aplica a regra de velocidade e grava em `decisions`; o estado perdido no rebalance foi observado.
3. **Métricas e primeiro estresse.** Pronto quando: Prometheus e Grafana mostram vazão, lag por partição e p99, e a primeira rodada de estresse tem número registrado.
4. **Exactly-once e teste de matar consumer.** Pronto quando: com transações Kafka, matar um consumer no meio da execução não perde nem duplica nenhuma decisão, comprovado por contagem.
5. **Estado com changelog e novas regras.** Pronto quando: o estado é restaurado de um tópico changelog após rebalance e as regras de valor e de viagem impossível funcionam.
6. **Fila de investigação.** Pronto quando: workers lentos consomem os casos suspeitos com backpressure, retry com backoff e DLQ, e uma falha forçada termina na DLQ.
7. **Escrita em lote no Postgres.** Pronto quando: as decisões são gravadas em lote no Postgres e a contagem bate com o tópico `decisions`.
8. **3 brokers e relatório final.** (Concluída.) Pronto quando: o cluster tem 3 brokers com replicação, a queda de um broker não perde dados, e o relatório final traz o máximo medido e o gargalo.
