# scyther-worker

O núcleo do Scyther: consome `cmd.video.process`, extrai os frames com ffmpeg, entrega o zip
e a miniatura no S3 e publica `evt.video.*`. É o protótipo dos investidores
(`scyther-docs/_referencia/projeto-base/main.go`) reescrito como serviço de produção.

Design, ADRs e contratos: [`scyther-docs`](https://github.com/scyther-cutter/scyther-docs)
(§5.6 do design, C4 nível 3, UML 6 e diagramas de sequência 8 e 10).

## Como rodar

Pré-requisitos: Go 1.27, ffmpeg/ffprobe no `PATH` e Docker. O `scyther-chart` precisa estar
clonado ao lado deste repositório.

```sh
make test       # testes rápidos (segundos), sem Docker
make test-all   # + integração com RabbitMQ, S3 (RustFS) e Redis em contêineres
make cover      # todos os testes; falha se a cobertura não for 100%
make lint       # gofmt + go vet (o CI roda também o golangci-lint, ver .golangci.yml)
make run        # docker compose: ambiente do scyther-chart + worker
```

**Regra: 100% de cobertura.** O `make cover` mede todo o código de produção (`cmd/` e
`internal/`, menos `internal/testutil`) e lista as funções que ficaram abaixo. Quando uma linha
parecer impossível de testar, a saída é rever o código: erro que nunca acontece vira `panic`
explícito ou some, e dependência difícil de provocar vira interface (ver `channelOpener` em
`internal/adapters/amqp`).

Com o compose de pé, o worker expõe `http://localhost:8081/healthz`, `/readyz` e `/metrics`.

## Como o código está organizado

Arquitetura hexagonal ("limpa"), igual ao UML 6. As setas de dependência sempre apontam para
dentro:

```
cmd/worker/main.go        ← monta tudo: config → adaptadores → caso de uso → consumer
internal/
  domain/                 ← regras puras: limites, progresso, códigos de erro. Não importa ninguém.
  app/                    ← caso de uso ProcessVideo: orquestra as portas, publica evt.video.*
  ports/                  ← interfaces que o caso de uso precisa (Storage, Publisher, ...)
  messaging/              ← tradução domínio ⇄ JSON dos contratos
  adapters/
    amqp/                 ← Consumer (entrada) e Publisher (saída) do RabbitMQ
    s3/  redis/  ffmpeg/  ← implementações das portas
    httpserver/           ← /healthz, /readyz e /metrics
  observability/          ← trace OTLP e métricas Prometheus
  config/                 ← variáveis de ambiente
test/integration/         ← ponta a ponta com contêineres reais
contracts/                ← cópia dos JSON Schemas (make sync-contracts / check-contracts)
```

Quem decide o destino de cada mensagem é o consumer, a partir do `Outcome` do caso de uso:

| Outcome / erro | O que acontece com a mensagem |
|---|---|
| `Completed`, `Failed` | ack (o evento já foi publicado com confirm) |
| `Retry` (tentativa 1 ou 2) | republicada com `attempt+1` em `.retry.5s` / `.retry.30s`, depois ack |
| `Exhausted` (tentativa 3) | `evt.video.failed` publicado, cópia na `.dlq`, ack |
| falha ao publicar, shutdown | nack com requeue (reprocessar é seguro: chaves determinísticas) |
| mensagem inválida, bug | nack sem requeue → DLQ |

O zip e a miniatura vão para `outputs/{userId}/{videoId}/{execution}/`. O `execution` vem do pedido e
é repetido em todos os `evt.video.*`, para a API reconhecer o resultado de uma execução anterior.
Um pedido sem o campo grava em `outputs/{userId}/{videoId}/`, e os eventos dele também vão sem o campo.

## Configuração

| Variável | Padrão | |
|---|---|---|
| `AMQP_URL` | obrigatória | |
| `REDIS_URL` | obrigatória | |
| `S3_BUCKET` | obrigatória | |
| `S3_ENDPOINT` | vazio (AWS) | `http://s3:9000` no compose |
| `S3_REGION` | `us-east-1` | |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | vazio | vazio = credenciais padrão do SDK (LabRole) |
| `S3_USE_PATH_STYLE` | `false` | `true` para o RustFS |
| `AMQP_QUEUE` / `AMQP_EXCHANGE` | `scyther-worker.process` / `scyther.events` | |
| `WORKER_CONCURRENCY` | nº de CPUs | vídeos ao mesmo tempo (= prefetch) |
| `WORK_DIR` | `/work` | disco efêmero (`emptyDir`) |
| `MAX_SIZE_BYTES` / `MAX_DURATION` | 2 GiB / `30m` | |
| `PROGRESS_TTL` | `1h` | TTL do último progresso no Redis |
| `SHUTDOWN_TIMEOUT` | `5m` | espera dos jobs no SIGTERM; alinhar com `terminationGracePeriodSeconds` |
| `HTTP_ADDR` | `:8080` | |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | vazio | ex. `http://alloy:4318`; vazio = spans não exportados |
| `OTEL_SERVICE_NAME` | `scyther-worker` | |

No Kubernetes, o pod precisa de `securityContext.fsGroup: 65532` para o usuário `nonroot`
conseguir escrever no `emptyDir` montado em `/work`.

## Observabilidade

**Trace.** O consumer continua o trace do header `traceparent` do comando (W3C) e abre um span
`scyther-worker.process process`, com filhos para cada etapa: `baixar e validar vídeo`,
`extrair frames`, `gerar miniatura` e `enviar zip`. Os eventos publicados levam o traceparent
desse span, então API → worker → notification aparece como um trace só no Tempo. Sem
`OTEL_EXPORTER_OTLP_ENDPOINT` nada é exportado e o traceparent recebido segue adiante intacto.
Se o exporter não subir, o worker registra um aviso e processa normalmente.

**Métricas** (`/metrics`):

- `scyther_worker_jobs_total{outcome}`, com `outcome` em `completed`, `failed`, `retry`,
  `exhausted`, `requeued`, `dead_letter` e `invalid`.
- `scyther_worker_job_duration_seconds{outcome}` (histograma).
- `scyther_worker_jobs_in_flight`: vídeos em processamento no pod.
- Métricas do runtime Go e do processo.

## CI

`.github/workflows/ci.yml`, em todo PR e na `main`:

1. `quality`: `make lint`, golangci-lint, `make cover` (integração com Testcontainers e gate
   de 100%) e SonarCloud quando o secret `SONAR_TOKEN` existe.
2. `contracts`: `make check-contracts` contra o `scyther-docs` (secret `DOCS_TOKEN`).
3. `image`: build e scan do Trivy (falha com CVE alta ou crítica que tenha correção).
4. `publish` (só na `main`): carrega a imagem já escaneada e faz push no ECR com a tag do commit
   e `latest`. Fica num job à parte para as credenciais nunca dividirem o runner com o scanner. O push precisa dos secrets `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY` e `AWS_SESSION_TOKEN` da sessão do Academy, que expiram a cada sessão.

## Go para quem vem de TypeScript

Os conceitos usados aqui, com o arquivo onde aparecem pela primeira vez:

- **Pacote = diretório.** Nome com letra maiúscula é público (exportado); minúscula é privado
  ao pacote. `internal/` não pode ser importado de fora do módulo.
- **Erros são valores**, não exceções: a função devolve `(resultado, error)` e quem chama
  checa `if err != nil`. `errors.Is` / `errors.As` olham a cadeia de erros embrulhados com
  `%w` (`internal/domain/errors.go`, `internal/app/process_video.go`).
- **Interfaces são implícitas**: um tipo satisfaz a interface só por ter os métodos. Por isso os
  fakes dos testes são structs simples (`internal/ports/ports.go`,
  `internal/app/process_video_test.go`).
- **`context.Context`** carrega prazo e cancelamento; vai como primeiro parâmetro de tudo que
  pode demorar. O SIGTERM vira um `ctx` cancelado (`cmd/worker/main.go`).
- **Goroutines e canais**: `go f()` roda `f` em paralelo; canais (`chan`) trocam valores entre
  goroutines; `sync.WaitGroup` espera várias terminarem; `sync.Mutex` protege dados
  compartilhados (`internal/app/zip.go`, `internal/adapters/amqp/consumer.go`).
- **`defer`** agenda uma limpeza para quando a função retornar.
- **Testes** ficam ao lado do código (`*_test.go`), no estilo "table-driven", e rodam com
  `go test`. `-race` detecta acesso concorrente sem proteção.

Toda action de terceiros é fixada por SHA de commit, com a versão em comentário.
