# MSK Serverless vs Kinesis Data Streams: o guia técnico para escolher o orquestrador certo do seu pipeline streaming

## A pergunta que custa caro responder errado

Toda fintech regulada que opera no Brasil enfrenta, em algum momento da sua jornada de plataforma de dados, a mesma pergunta deceptivamente simples: **"streaming, vamos com Kafka ou Kinesis?"**. A resposta, dada de cabeça, costuma vir embalada em razões fracas: "Kafka porque o time já conhece", "Kinesis porque é AWS nativo", ou pior, "vamos pelo mais barato". Nenhuma dessas três responde a pergunta de verdade — porque streaming não é commodity, e a escolha errada cria dívida técnica que se paga em latência, complexidade operacional, lock-in regional ou conta no fim do mês.

Este artigo apresenta um comparativo técnico profundo entre **Amazon MSK Serverless** e **Amazon Kinesis Data Streams**, dois serviços que resolvem o mesmo problema (event streaming durável e em tempo real) com filosofias diferentes. Vou usar um caso de uso real — um sistema de detecção de movimentos anômalos para uma corretora — provisionado integralmente via CloudFormation, com os dois serviços rodando lado a lado consumindo a mesma fonte de dados, e ambos gravando no mesmo OpenSearch Serverless para que você possa comparar visualmente o resultado.

## O caso: Capivara Capital

A **Capivara Capital** é uma corretora brasileira de médio porte, fictícia mas verossímil, com cerca de 80 mil clientes ativos e foco em renda variável internacional. O time de plataforma precisa montar um sistema que monitore **em tempo quase real** os preços e volumes das ações de alta liquidez na NYSE. Para a demo, o template usa os símbolos **AAPL, MSFT, NVDA, TSLA, AMZN** porque garantem volume robusto de trades em qualquer horário de pregão. Em produção real, a Capivara substituiria pelos ADRs brasileiros (PBR, VALE, ITUB, BBD, ABEV) durante o pregão da NYSE — basta trocar o parâmetro `TickersToTrack` no CloudFormation.

Os requisitos são típicos de fintech regulada:

- **Latência fim-a-fim abaixo de 5 segundos** entre o trade acontecer na NYSE e aparecer no dashboard de risco.
- **Retenção de 90 dias** de todo histórico de trades para auditoria CVM e BACEN, mesmo que a janela ativa de análise seja só os últimos 30 minutos.
- **Replay** — em caso de bug no consumer, o time precisa ser capaz de reprocessar a última hora de eventos sem perda.
- **Ordenação por instrumento** garantida — duas execuções consecutivas de NVDA não podem aparecer fora de ordem no dashboard.
- **Custo previsível** — a corretora paga commission por trade, não pode comprometer margem com infraestrutura de plataforma.

A fonte de dados escolhida foi o **WebSocket do Finnhub** (free tier para teste, plano pago em produção), que entrega trades em push com payload `{symbol, price, volume, timestamp}` na ordem em que acontecem na NYSE. Volume médio durante o pregão: ~50 trades/segundo distribuídos entre os 5 tickers, com picos pontuais de 300+ trades/segundo nos minutos de abertura e fechamento.

A pergunta que o time precisa responder antes de provisionar: **MSK Serverless ou Kinesis Data Streams?**

## Anatomia dos dois serviços

### Amazon MSK Serverless

MSK Serverless é a oferta gerenciada da AWS para Apache Kafka, lançada em 2022 e amadurecida ao longo dos últimos anos. "Serverless" aqui significa que você não escolhe broker count, instance type, EBS size ou Zookeeper config — a AWS escala tudo automaticamente baseado no throughput que você efetivamente usa. O que você cria é apenas um **cluster** com `ClientAuthentication` (IAM SASL/OAuth) e `VpcConfigs` apontando subnets em pelo menos 2 AZs.

A interface continua sendo **100% Kafka-compatível**: você usa as mesmas client libraries (`confluent-kafka`/librdkafka, `kafka-python`, `kafkajs`, etc.), o mesmo conceito de topics, partitions, consumer groups, offsets. Para códigos legados que vinham de Kafka self-managed ou de Confluent Cloud, a migração é praticamente trocar o `bootstrap.servers` e adicionar a lib de autenticação IAM.

Vale lembrar que MSK Serverless é uma **modalidade** do MSK — existe também o MSK **Provisioned** clássico, em que você escolhe quantos brokers, qual instance type (`kafka.m5.large` etc), tamanho dos EBS volumes e número de AZs (2 ou 3). O Provisioned dá mais controle e suporta múltiplos modos de autenticação (mutual TLS + Kafka ACLs, SASL/SCRAM + ACLs, ou IAM Access Control), enquanto o **Serverless aceita exclusivamente IAM Access Control** — escolha que simplifica enormemente a operação mas amarra a postura de segurança ao modelo IAM da AWS.

Ordering é garantida **por partição**. Throughput cobrado em ingress (USD 0,11/GB), egress (USD 0,05/GB) e horas de partição (USD 0,0015/h por partição ativa).

Tamanho máximo de mensagem default no Kafka é **1 MB**, mas com configuração customizada pode chegar a **10 MB**. Em MSK Serverless o default é mantido em 1 MB e a configuração custom não é exposta — quem precisa de mensagens maiores deve usar Provisioned.

### Amazon Kinesis Data Streams

Kinesis é o serviço nativo da AWS para event streaming, lançado em 2013, anos antes do MSK. A abstração é diferente: em vez de "topics com partitions" você tem "**streams** com **shards**". Cada shard ingere até 1 MB/s ou 1.000 records/s e entrega até 2 MB/s no modo standard (ou 2 MB/s **por consumer** no modo Enhanced Fan-Out). Você escolhe entre **provisioned mode** (pré-aloca shards e paga por hora-shard) ou **on-demand mode** (autoscaling, paga por throughput consumido).

A interface é **AWS API**, não Kafka. SDKs em todas as linguagens AWS suportadas, integrações nativas com Lambda, Firehose, Kinesis Data Analytics, e prática zero-code para enviar dados via Kinesis Producer Library (KPL) ou Kinesis Agent.

Ordering é garantida **por shard** (que é determinado pela `partition key` que você manda em cada record). Retenção configurável de 24 horas a 365 dias. **Imutabilidade** total — uma vez inserido, o record não pode ser deletado, apenas expira pela política de retenção. Isso é uma propriedade interessante para auditoria regulatória: você tem garantia técnica de que ninguém adulterou o stream.

Cobrança em on-demand: USD 0,04/h por stream + USD 0,04/GB write + USD 0,04 por milhão de records de write. **Tamanho máximo de record: 1 MB.** Para mensagens maiores que isso, você quebra em chunks no producer e remonta no consumer (padrão similar ao S3 multipart upload), ou troca para MSK Provisioned.

## Comparação técnica detalhada

### Latência

Em laboratório controlado, MSK Serverless e Kinesis Data Streams entregam latências fim-a-fim semelhantes — entre 200 ms e 800 ms na média, dependendo de payload size e load. Kinesis tende a ter **p99 mais previsível** (raramente passa de 1 s), enquanto MSK pode picar para 2-3 s nos primeiros segundos após uma escalada brusca de throughput, porque internamente está provisionando partições novas. Para o caso da Capivara, com requisito de 5 s, ambos atendem com folga.

Quando latência ultra-baixa é crítica, Kinesis tem a opção de **Enhanced Fan-Out**: em vez do polling tradicional onde os consumers chamam `GetRecords` em intervalos regulares (~200 ms de latência), o Kinesis **empurra** os records via HTTP/2 (`SubscribeToShard`) com latência de ~70 ms. Cada consumer Enhanced Fan-Out recebe 2 MB/s **dedicados** por shard — então 5 consumers em um stream com 10 shards têm 100 MB/s de read agregado, sem competir entre si. Custo adicional considerável (paga por consumer-shard-hour além do throughput), mas é a feature que permite arquiteturas multi-consumer de verdade no Kinesis sem starvation.

MSK não tem equivalente direto a Enhanced Fan-Out porque o modelo Kafka já assume que cada consumer group lê independentemente — a "competição por bandwidth" simplesmente não existe da mesma forma.

### Ordering, particionamento e resharding

Os dois oferecem ordering forte por chave. A diferença fica nos detalhes operacionais.

No **Kafka**, você pode **adicionar partições** a um topic existente, mas **não remover**. Adicionar partições invalida o ordering anterior — chaves que iam para a partição N podem passar a ir para a partição N+5 após a expansão, e o ordering em relação aos eventos antigos da mesma chave se quebra. A solução clássica é criar topic novo, migrar producers, drenar consumers no antigo. MSK Serverless herda essa limitação do Kafka.

No **Kinesis**, o resharding é mais flexível mas tem suas próprias armadilhas. Você pode fazer **shard splitting** (dividir um shard em dois — útil para aumentar capacidade ou dividir um "hot shard" cuja partition key recebe tráfego desproporcional) ou **shard merging** (combinar dois shards de baixo tráfego em um). A operação é online via `UpdateShardCount`, mas durante a transição alguns records podem aparecer em ordem ligeiramente diferente — se você começar a ler do child shard antes de completar o read do parent, pode receber records de uma chave fora de ordem. A Kinesis Client Library (KCL) tem a lógica de "drenar parent antes de ler child" embutida, então em consumer KCL o problema some.

Há também limitações duras de scaling no Kinesis: resharding não é paralelo (uma operação por vez, ~5-10 segundos cada), você não pode mais que dobrar ou reduzir pela metade o número de shards num período de 24 horas, e o limite hard é 10.000 shards por stream. Para 1.000 shards, dobrar para 2.000 leva aproximadamente 8 horas e 20 minutos. Capacidade precisa ser planejada com antecedência se você está em provisioned mode.

Para a Capivara, `partition_key = symbol` garante que todos os trades de NVDA vão para a mesma partição/shard, preservando ordem. Os dois resolvem.

### Replay e retention

**Kinesis** retém de 24h (default) a 365 dias. Mudança de retention é instantânea via API. Replay é por timestamp: você manda um consumer ler `AT_TIMESTAMP` de uma hora atrás e o Kinesis posiciona o cursor lá.

**MSK Serverless** tem limite hard de **24 horas de retention** por enquanto — é uma limitação técnica do modelo serverless. Para reter mais, você precisa configurar **MSK Connect com S3 Sink Connector** que copia para S3 continuamente, e reler do S3 quando precisar de replay histórico. MSK Connect é o serviço gerenciado da AWS para Kafka Connect, cobra USD 0,11 por worker-hora e você implanta plugins comunitários (S3 Sink, JDBC, MongoDB, OpenSearch, Debezium para CDC) com poucos cliques.

Para o requisito de retenção de 90 dias da Capivara, **Kinesis ganha por simplicidade**. MSK Serverless força arquitetura mais complexa (Connect + S3 + processo de replay customizado).

### Throughput limits

| Métrica | MSK Serverless | Kinesis on-demand |
|---|---|---|
| Throughput máximo por cluster/stream | 200 MB/s ingress | 200 MB/s write |
| Records/segundo | Sem limite hard, depende de payload | 200.000/s |
| Tamanho máximo de mensagem | 1 MB (não configurável) | 1 MB |
| Auto-scaling | Sim, transparente | Sim, mas com cooldown de ~15 min |
| Shards/partições máximas | Sem limite documentado | 10.000 por stream |

Os dois cobrem o pico de 300 trades/s da Capivara sem suar.

### Tratamento de duplicatas

Esse é um detalhe que acaba surpreendendo times que estão começando com streaming. **Os dois serviços podem entregar a mesma mensagem mais de uma vez** em condições específicas:

**Lado do producer.** Se o producer envia um record e a confirmação (ACK) não chega de volta antes do timeout (rede instável, broker reciclando, etc.), a maioria das libs faz retry automático. O record vai para o stream/topic com sequence numbers diferentes, mas payload idêntico. Solução padrão: o producer embute um **ID único de aplicação** dentro do payload (UUID, ou um hash determinístico baseado em campos da mensagem), e o consumer faz dedup por esse ID.

**Lado do consumer.** Se o consumer processa um record e morre antes de fazer commit do offset/checkpoint, ao reiniciar ele lê de novo a partir do último checkpoint conhecido — incluindo o record que já foi processado. Acontece quando workers terminam inesperadamente, instâncias são adicionadas/removidas, partitions/shards passam por rebalance, ou simplesmente quando você faz deploy de versão nova. A solução clássica é **idempotência no consumer**: a operação de write no destino (banco, OpenSearch, S3) precisa ser segura para acontecer múltiplas vezes com o mesmo input. Idealmente, o write final usa o ID único da mensagem como `_id` do documento — o destino assume responsabilidade de "ignorar duplicatas".

Para o caso da Capivara, o write no OpenSearch usa o `timestamp+symbol+price+volume` como composite key. Trades duplicados sobrescrevem o documento sem multiplicar contagem.

### Integração com o ecossistema

Aqui é onde o jogo muda de fato. **Kinesis** tem integração nativa zero-code com:

- **Lambda** (event source mapping com tunings finos: `BatchSize`, `MaximumBatchingWindowInSeconds`, `ParallelizationFactor`, `MaximumRecordAgeInSeconds`)
- **Kinesis Data Firehose** (delivery automática para S3, Redshift, OpenSearch, Splunk, Datadog, sem código). Suporta conversão JSON → Parquet/ORC nativamente para S3, compressão GZIP/SNAPPY, e transformações Lambda inline (CSV → JSON, masking de PII, enriquecimento). Near real-time (buffer baseado em tempo ou tamanho).
- **Kinesis Data Analytics / Managed Service for Apache Flink** — SQL e Flink jobs em streaming, sem provisionar Kafka.
- **CloudWatch Metrics** detalhadas por shard sem nenhuma configuração.
- **EventBridge Pipes** — passar eventos para outros serviços AWS sem Lambda intermediário.

**MSK** se conecta com Lambda também (event source mapping específico, com auth IAM), mas as integrações com Firehose, Analytics e EventBridge Pipes são **mais novas e menos maduras**. Em compensação, MSK abre um universo de integrações via **MSK Connect**: conectores para JDBC, MongoDB, Snowflake, Salesforce, Debezium para CDC, OpenSearch e ~150 outros plugins comunitários ou comerciais. Se você precisa puxar dados de Postgres on-prem para o stream, Debezium + MSK Connect resolve em 1 dia. Fazer o mesmo com Kinesis exige escrever um custom Lambda ou usar uma ferramenta third-party como Striim.

### Latência de cold start

MSK Serverless leva entre **5 e 15 minutos** para ficar `ACTIVE` após o `CreateCluster`. Kinesis Data Streams fica disponível em **segundos**. Para iteração rápida em desenvolvimento, Kinesis é dramaticamente melhor — testes de integração podem criar e destruir streams em pipeline CI/CD. Com MSK, você precisa manter um cluster sempre vivo só para rodar testes.

### Lock-in regional e portabilidade

**Kafka é open source.** Se amanhã sua empresa decidir migrar para outro cloud provider ou para um Kafka self-hosted no on-premises, a quantidade de código que você precisa mudar é mínima — só a auth e o bootstrap. MSK Serverless preserva 100% essa portabilidade.

**Kinesis é proprietário AWS.** Mover para outro cloud significa reescrever todos os producers e consumers. Não é problema se sua empresa é "AWS-only" e tem essa estratégia documentada, mas é fator decisivo se você opera multi-cloud ou tem cláusula contratual de portabilidade.

### Kinesis Data Streams vs SQS — uma confusão comum

Vale clarificar uma confusão recorrente: **Kinesis não é SQS, e SQS não é Kinesis**. Apesar de ambos lidarem com mensagens, os modelos são fundamentalmente diferentes:

- **Kinesis**: stream durável e ordenado, múltiplos consumers leem o mesmo dado independentemente, retenção de até 365 dias, replay nativo. Escolha quando você precisa de **histórico** e **multi-consumer**.
- **SQS**: fila tradicional, cada mensagem é consumida uma vez (e some), sem ordering global no Standard (ordering só no FIFO), retenção máxima de 14 dias. Escolha quando você precisa de **work distribution** entre workers.

Comparar Kinesis com SQS é como comparar um livro de história com uma to-do list. A Capivara precisa de stream (Kinesis ou Kafka), porque múltiplos consumers (dashboard, sistema de risco, archival, analytics) precisam ler os mesmos trades sem competirem entre si.

## Custos lado a lado: o cenário da Capivara

Vamos quantificar o caso real, considerando 30 dias de operação com 50 trades/s média e 5 minutos de pico diário a 300 trades/s. Cada trade é um JSON de aproximadamente 200 bytes.

**Volume mensal:** 50 trades/s × 86.400s/dia × 30 dias = ~130 milhões de records. Em bytes: 26 GB ingress.

### MSK Serverless

| Componente | Cálculo | Custo |
|---|---|---|
| Hora de cluster | 730h × USD 0,75 | USD 547,50 |
| Storage (1 dia retention × 26 GB) | 26 GB × USD 0,10 | USD 2,60 |
| Ingress | 26 GB × USD 0,11 | USD 2,86 |
| Egress (1 consumer = 1x volume) | 26 GB × USD 0,05 | USD 1,30 |
| Hora de partição (4 partitions) | 4 × 730h × USD 0,0015 | USD 4,38 |
| **Total mensal** | | **USD 558,64** |

> **Nota:** o custo da hora de cluster é o dominante e fixo. MSK Serverless não escala para zero — você paga USD 0,75/hora desde o instante em que cria o cluster, mesmo que mande zero mensagens.

### Kinesis Data Streams (on-demand)

| Componente | Cálculo | Custo |
|---|---|---|
| Hora de stream | 730h × USD 0,04 | USD 29,20 |
| Write throughput | 26 GB × USD 0,04 | USD 1,04 |
| Write requests | 130M / 1M × USD 0,04 | USD 5,20 |
| Read (consumer GetRecords) | 26 GB × USD 0,04 | USD 1,04 |
| Retention extra (90 dias = 89 dias adicionais × 26 GB) | 26 × 89 × USD 0,04/GB-mês ÷ 30 | USD 3,08 |
| **Total mensal** | | **USD 39,56** |

**Diferença de custo: 14x.** Para o caso da Capivara, **Kinesis sai 14 vezes mais barato** que MSK Serverless rodando o mesmo workload. Esse fator escala com volumes maiores, mas o ponto de inflexão (onde MSK começa a ser competitivo) está em torno de 1.000-2.000 trades/segundo sustentados, ou quando você precisa de retention longa nativa do Kafka.

## Vantagens e desvantagens com nuance

### Vantagens do MSK Serverless

- **Compatibilidade Kafka 100%** — code reuse de aplicações Kafka existentes sem reescrita.
- **Ecossistema enorme** — MSK Connect, Schema Registry, ksqlDB, Flink integration. Se você usa Debezium, Confluent, Apicurio, MSK é caminho natural.
- **Multi-VPC e cross-account** nativos, com VPC peering ou PrivateLink.
- **Portabilidade** — sua arquitetura sobrevive a uma futura troca de cloud.
- **Maturidade do protocolo** — Kafka existe desde 2011, ferramentas operacionais (kafkacat, kafka-ui, lenses.io) são robustas.

### Desvantagens do MSK Serverless

- **Custo base alto** — USD 547/mês mínimo só pelas horas de cluster. Pequenos volumes não compensam.
- **Cold start lento** — 10-15 min para criar cluster, ruim para CI/CD efêmero.
- **Retention 24h hard limit** — força arquitetura adicional de archival para casos com retenção longa.
- **Curva de aprendizado** — IAM SASL, partition strategy, consumer group rebalancing, offset management. Não é "mande mensagem, leia mensagem".
- **Auth limitada a IAM** — em Provisioned você pode escolher mTLS+ACLs, SASL/SCRAM+ACLs ou IAM. No Serverless é só IAM. Para integração com sistemas legados que esperam autenticação Kafka tradicional, isso pode ser bloqueador.
- **Integrações nativas AWS limitadas** — Firehose e Pipes ainda são experiência menor que com Kinesis.

### Vantagens do Kinesis

- **Custo proporcional ao uso real** — a Capivara paga USD 40/mês pelo workload dela, sem mínimo punitivo.
- **Setup imediato** — stream criado e usável em segundos.
- **Integrações AWS nativas** — Firehose entrega no OpenSearch sem 1 linha de código, Lambda triggers com 5 parâmetros de tuning, Pipes para EventBridge e Step Functions.
- **Retention nativa até 365 dias** — replay e auditoria longas sem tooling extra.
- **Imutabilidade nativa** — uma vez gravado, o record não pode ser apagado nem alterado, só expirar. Propriedade útil para compliance.
- **Operacional simples** — sem partition rebalancing, consumer group management ou broker monitoring.
- **Enhanced Fan-Out** — entregas push em ~70ms para arquiteturas multi-consumer críticas.

### Desvantagens do Kinesis

- **Lock-in AWS** — código Kinesis-specific não roda fora da AWS.
- **Ecossistema fechado** — sem equivalente direto a Debezium, Connect, Schema Registry. Você implementa.
- **Limites por shard** — em provisioned mode, 1 MB/s write e 2 MB/s read é fácil de atingir em workloads de alta cardinalidade.
- **Scaling com cooldown** — não é possível dobrar shards mais que uma vez por 24h, planejar capacidade pra picos sazonais é necessário.
- **Granularidade de ordering** — particionamento por `partition key` que vira hash determinístico, sem controle fino sobre quantas chaves vão para o mesmo shard.
- **Hot shards** — se sua partition key tem cardinalidade baixa (ex: poucos tickers), pode haver shards saturados enquanto outros ficam ociosos. Não há rebalance automático como no Kafka.

## Quando ainda faz sentido MSK Provisioned (em vez de Serverless)

Para volumes altíssimos sustentados (>10.000 msg/s 24/7), MSK **Provisioned** começa a ser mais barato que Serverless porque você dimensiona brokers para o seu pico real e paga por hora de instância EC2 (mais previsível). É também o único caminho se você precisa de:

- **Mensagens >1 MB** (até 10 MB com configuração custom).
- **Tiered storage longa** — Kafka 3.6+ permite hot data em SSD e tiered para storage barato (S3) automaticamente.
- **Modo de autenticação não-IAM** — mTLS com Kafka ACLs ou SASL/SCRAM com ACLs, comuns em ambientes que integram Kafka self-managed legacy.
- **Versão Kafka específica** — MSK Provisioned permite escolher (até 3.7+ KRaft mode), Serverless te dá a versão atual disponível.
- **Customizações de broker config** — `log.retention.ms`, `compression.type`, `min.insync.replicas`, etc.

Para a Capivara, o volume não justifica — Serverless ou Kinesis cobrem com folga.

## Tabela de decisão rápida

| Critério | MSK Serverless | Kinesis | Vencedor |
|---|---|---|---|
| Compatibilidade Kafka | ✅ 100% | ❌ | MSK |
| Setup time | 10-15 min | <1 min | Kinesis |
| Custo base mensal mínimo | USD 547+ | USD 29 | Kinesis |
| Retention nativa longa | 24h | até 365 dias | Kinesis |
| Imutabilidade nativa | ✅ (Kafka log) | ✅ explícita | Empate |
| Lambda triggers | Sim, IAM auth | Sim, mais maduro | Kinesis (ligeiro) |
| Firehose integration | ❌ | ✅ nativo | Kinesis |
| JSON → Parquet automatic | ❌ | ✅ via Firehose | Kinesis |
| Connectors (Debezium, JDBC, etc) | ✅ via MSK Connect | ❌ | MSK |
| Schema Registry | ✅ Glue Schema Registry | ✅ Glue Schema Registry | Empate |
| Portabilidade multi-cloud | ✅ | ❌ | MSK |
| Ordering | Por partition | Por shard | Empate |
| Mensagens > 1 MB | ❌ Serverless / ✅ Provisioned | ❌ | MSK Provisioned |
| Modos de auth | Só IAM | IAM | Empate |
| Equipe sem experiência Kafka | ❌ Curva alta | ✅ Mais simples | Kinesis |
| Equipe vinda de Kafka | ✅ Zero retreinamento | ❌ Reaprender | MSK |
| Cross-account / Multi-VPC | ✅ | ✅ via PrivateLink | Empate |
| Enhanced fan-out (low latency) | ❌ | ✅ ~70ms | Kinesis |

## A arquitetura da prova

Para ajudar a Capivara (e você) a tomar a decisão fundamentada, montei uma arquitetura experimental que provisiona **os dois serviços lado a lado**, consumindo a mesma fonte (WebSocket Finnhub) e gravando no mesmo backend de visualização (OpenSearch Serverless). O produtor é um container ECS Fargate ARM64 com 0.25 vCPU rodando Python — minimalista o suficiente para ter custo desprezível (~USD 9/mês) mas robusto para manter um WebSocket aberto 24/7 com reconexão automática.

```
       Finnhub WebSocket
              │
              ▼
    ┌─────────────────────┐
    │  ECS Fargate ARM64  │   (1 task, 0.25 vCPU, reconnect loop)
    │  Producer Python    │
    └──────────┬──────────┘
               │
        ┌──────┴──────┐
        │             │
        ▼             ▼
  ┌──────────┐  ┌──────────┐
  │   MSK    │  │ Kinesis  │
  │Serverless│  │   DS     │
  └────┬─────┘  └────┬─────┘
       │             │
       ▼             ▼
  ┌──────────┐  ┌──────────┐
  │  Lambda  │  │  Lambda  │
  │ Consumer │  │ Consumer │
  │   MSK    │  │ Kinesis  │
  └────┬─────┘  └────┬─────┘
       │             │
       └──────┬──────┘
              ▼
    ┌─────────────────────┐
    │ OpenSearch Server-  │
    │ less Collection     │
    │  (índices separados │
    │   por fonte)        │
    └─────────────────────┘
```

Cada trade que chega no WebSocket é enviado **simultaneamente** para MSK (topic `trades`) e Kinesis (stream `capivara-capital-kinesis`). Dois consumers Lambda independentes leem os respectivos streams e gravam em índices separados do OpenSearch (`trades-msk` e `trades-kinesis`). Isso permite, no dashboard final, comparar:

- **Latência** — quanto tempo cada caminho leva entre o evento na NYSE e o documento aparecer no índice.
- **Volume processado** — confirmar que ambos recebem 100% dos eventos do producer.
- **Distribuição por ticker** — gráficos paralelos das mesmas séries temporais, validando que ordering está preservada nos dois.

## Decisões de implementação que valem destaque

### Producer com `confluent-kafka` (librdkafka), não `kafka-python`

A escolha da library Kafka é mais consequente do que parece. **`confluent-kafka` é um wrapper Python da `librdkafka`**, lib C de altíssima performance mantida pela Confluent. Implementa OAuth callback (necessário pra MSK IAM auth) corretamente, suporta produção assíncrona com batching agressivo, e é o que rodaria em produção. **`kafka-python`** é uma reimplementação puro-Python, mais lenta e com suporte OAuth menos maduro. Para um Producer que precisa sustentar 300 msg/s sem perda, `confluent-kafka` é a escolha defensável.

### Tópico criado explicitamente via `AdminClient`

Em vez de depender de `auto.create.topics.enable` (que muitos clusters de produção desabilitam por questões de governança), o Producer chama `AdminClient.create_topics()` no startup com configuração explícita: 2 partitions, replication factor 3. Isso elimina race condition e dá visibilidade total da topologia do tópico desde o primeiro deploy.

### Reconnect loop infinito no WebSocket

O Finnhub fecha conexões idle ou em manutenção do servidor. Sem tratamento, o ECS task morre e o ECS Service reinicia (com delay de ~30s). Em vez disso, o Producer envolve `ws.run_forever()` em um `while True` com `time.sleep(10)` no fechamento — reconecta sozinho em 10s sem o ECS precisar reciclar o container. Resultado: **uptime efetivo > 99.9%** mesmo com instabilidades upstream.

### Discovery dinâmico do bootstrap broker

CloudFormation não expõe o `BootstrapBrokerStringSaslIam` do MSK Serverless via `!GetAtt`. A solução típica seria Custom Resource Lambda + SSM Parameter, mas isso adiciona complexidade. Optei por descoberta dinâmica no Producer: ao iniciar, faz `kafka:ListClustersV2` filtrado pelo nome do projeto, depois `kafka:GetBootstrapBrokers` para obter o endpoint. Adiciona ~2 segundos no startup mas mantém o template self-contained — a IAM role do Producer tem essas permissões adicionais (`kafka:ListClustersV2`, `kafka:GetBootstrapBrokers`, `kafka:DescribeClusterV2`).

### Teste TCP de conectividade pré-flight

Antes de tentar conectar via Kafka protocol, o Producer faz `socket.create_connection(host, port, timeout=10)` em cada broker do bootstrap. Se a primeira tentativa falhar, é problema de Security Group ou roteamento — diagnóstico em 10 segundos em vez de esperar timeout de 60s do Kafka client com mensagem de erro genérica. Pequena adição, grande economia de tempo de debug.

### IAM com ARN correto de tópico Kafka

Detalhe crítico que costuma quebrar: o ARN de um tópico no MSK Serverless tem formato `arn:aws:kafka:region:account:topic/<cluster-name>/<cluster-uuid>/<topic-name>` — três níveis após `topic/`, não dois. Templates antigos da AWS docs usavam `topic/<cluster-name>/<topic-name>` (dois níveis) e isso silenciosamente nega permissão. O wildcard correto pra dar acesso a todos os tópicos é `topic/${ProjectName}-msk/*/*`. O mesmo vale para consumer groups (`group/cluster-name/uuid/group-name`).

## Implementação: o que está no CloudFormation

O template entrega 35 recursos numa única stack:

- **VPC dedicada** (CIDR 10.40.0.0/16) com 2 subnets privadas em AZs diferentes (exigência do MSK Serverless), 1 subnet pública para o NAT Gateway e route tables apropriadas.
- **2 Security Groups** com ingress restritivo (porta 9098 do MSK só do SG dos clientes).
- **Secrets Manager** guardando a Finnhub API Key.
- **MSK Serverless cluster** com IAM authentication.
- **Kinesis Data Stream** em modo on-demand.
- **OpenSearch Serverless Collection** tipo `SEARCH` com as 3 policies obrigatórias (encryption, network, data access).
- **2 Lambdas Consumer** Python 3.12 ARM64, em VPC, com SigV4 para autenticar no OpenSearch via `aoss:APIAccessAll`.
- **Event Source Mapping** Kinesis → Lambda criado direto no template (o do MSK requer um passo manual após o tópico existir, descrito no passo a passo).
- **ECS Cluster + Task Definition + Service** para o Producer rodar 24/7 numa task Fargate minúscula com confluent-kafka, reconnect automático, e diagnóstico TCP pré-flight.
- **IAM Roles** com least privilege: Producer só pode escrever no MSK e no Kinesis específicos com ARNs corretos do MSK Serverless, Consumer só no OpenSearch da collection criada.

O Producer é o ponto mais interessante tecnicamente. Em vez de fazer build de imagem Docker própria (que exigiria pipeline de CI), ele usa a imagem pública oficial `public.ecr.aws/docker/library/python:3.12-slim` e instala as dependências (`confluent-kafka`, `aws-msk-iam-sasl-signer-python`, `websocket-client`, `boto3`) no startup via `pip install`. O código Python fica embutido no `command` da task definition como heredoc — reproduzível 100% via CloudFormation, sem dependência de S3 ou ECR build.

## Conclusão

Para o caso específico da Capivara Capital, **Kinesis é a escolha objetivamente correta**: 14x mais barato, retenção nativa de 90 dias, integração Firehose facilita exportação para S3 (compliance), Lambda trigger amadurecido, Enhanced Fan-Out disponível se a latência precisar baixar mais, e a equipe não precisa virar especialista em Kafka. MSK Serverless seria escolha defensável apenas se houvesse compromisso explícito com portabilidade multi-cloud ou se o time já tivesse expertise Kafka de uso anterior.

Para outras empresas, a decisão pode inverter: uma adtech que processa 50.000 eventos/segundo e usa Debezium para CDC do Postgres operacional vai escolher MSK sem dúvida, porque Kinesis sairia caro nesse volume e Debezium + Kinesis exige código custom. Uma startup de IoT com 100 dispositivos enviando telemetria a cada 30 segundos vai com Kinesis pelo custo zero efetivo.

A pergunta certa não é "Kafka ou Kinesis?". É **"qual desses entrega o que eu preciso pelo menor custo total de propriedade — incluindo curva de aprendizado, lock-in e ferramental?"**. Esse cálculo é distinto para cada arquitetura, e o template de prova ao final deste artigo permite que você reproduza a comparação na sua própria conta com custo proporcional de poucos dólares para validar.

---

*O CloudFormation completo, o código do Producer e dos Consumers, e o passo a passo executável estão disponíveis como artefatos separados deste artigo. Custo estimado para reproduzir: ~USD 4 em 2 horas, desde que você delete o stack após validar.*
