<p align="center">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/header/graph.svg?title=Gatuno+File+Processor&subtitle=Otimiza%C3%A7%C3%A3o+de+imagens+em+Go+com+libvips%2C+gRPC+e+Kafka&align=left&mode=dark" /><img alt="Gatuno File Processor" src="https://shieldcn.dev/header/graph.svg?title=Gatuno+File+Processor&subtitle=Otimiza%C3%A7%C3%A3o+de+imagens+em+Go+com+libvips%2C+gRPC+e+Kafka&align=left&mode=light" /></picture>
</p>

<p align="center"><img alt="Gatuno File Processor logo" src=".github/assets/logo.svg" width="96" /></p>

<p align="center"><b>Português (BR)</b> · <a href="README.en.md">English</a></p>

<p align="center">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/stars/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=dark" /><img alt="GitHub Stars" src="https://shieldcn.dev/github/stars/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/forks/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=dark" /><img alt="GitHub Forks" src="https://shieldcn.dev/github/forks/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/watchers/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=dark" /><img alt="Watchers" src="https://shieldcn.dev/github/watchers/gatuno-manga/file-processor.svg?variant=secondary&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/contributors/gatuno-manga/file-processor.svg?theme=emerald&size=sm&mode=dark" /><img alt="Contributors" src="https://shieldcn.dev/github/contributors/gatuno-manga/file-processor.svg?theme=emerald&size=sm&mode=light" /></picture>
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/license/gatuno-manga/file-processor.svg?variant=ghost&size=sm&mode=dark" /><img alt="License" src="https://shieldcn.dev/github/license/gatuno-manga/file-processor.svg?variant=ghost&size=sm&mode=light" /></picture>
</p>

<p align="center">
  <img alt="Go" src="https://shieldcn.dev/badge/Language-Go-00ADD8.svg?logo=go&variant=branded&size=sm" />
  <img alt="Apache Kafka" src="https://shieldcn.dev/badge/Messaging-Apache_Kafka-231F20.svg?logo=apachekafka&variant=branded&size=sm" />
  <img alt="MinIO" src="https://shieldcn.dev/badge/Storage-MinIO-C72E49.svg?logo=minio&variant=branded&size=sm" />
  <img alt="Prometheus" src="https://shieldcn.dev/badge/Metrics-Prometheus-E6522C.svg?logo=prometheus&variant=branded&size=sm" />
  <img alt="Docker" src="https://shieldcn.dev/badge/Tool-Docker-2496ED.svg?logo=docker&variant=branded&size=sm" />
</p>

# 📖 Sobre

O Gatuno File Processor é o serviço do Gatuno que processa os arquivos da plataforma. Ele recebe pedidos de forma síncrona, por gRPC, e assíncrona, pelo Kafka. Baixa o arquivo bruto de um storage compatível com S3 (MinIO, RustFS, AWS), grava o resultado no bucket de destino e publica um evento de conclusão.

- **Imagens:** conversão para WebP com `libvips` (via `bimg`), remoção de metadados (EXIF/IPTC), divisão automática de imagens muito altas e variantes em larguras menores sob demanda.
- **Metadados:** BlurHash, cor dominante e hash perceptual (pHash) de cada imagem.
- **Documentos:** rota para PDF e EPUB pelo Kafka. Hoje o PDF passa sem alteração e o EPUB é reempacotado.
- **Operação:** pool de workers com concorrência limitada, novas tentativas com backoff e dead-letter queue no Kafka, health checks (`/healthz`, `/readyz`) e métricas Prometheus (`/metrics`).

O contrato das variantes de múltiplas resoluções está em [docs/IMAGE_VARIANTS_INTEGRATION.md](docs/IMAGE_VARIANTS_INTEGRATION.md).

# 📋 Motivo

Foi criado para remover a responsabilidade do Node de processar os arquivos.

# 💻 Como iniciar

### Requisitos

- [Docker](https://docs.docker.com/get-started/get-docker/) com Docker Compose (opção Docker)
- [Go](https://go.dev/dl/) 1.23.0 ou superior (execução local)
- [libvips](https://www.libvips.org/install.html) com os headers de desenvolvimento (execução local)
- Um broker [Apache Kafka](https://kafka.apache.org/downloads) e um storage compatível com S3, como o [MinIO](https://min.io/download), acessíveis pelo serviço

### Instalação

1. Clone o repositório:

   ```sh
   git clone https://github.com/gatuno-manga/file-processor.git
   ```

2. Entre no diretório do projeto:

   ```sh
   cd file-processor
   ```

#### Opção 1: Docker

3. Crie o `.env` a partir do exemplo e ajuste os endereços do Kafka e do storage:

   ```sh
   cp .env.example .env
   ```

4. Suba o container. Os arquivos Compose usam a rede externa `gatuno_gatuno-net`. Se ela ainda não existir, crie com `docker network create gatuno_gatuno-net`.

   ```sh
   make prod   # imagem de produção
   make dev    # desenvolvimento com hot reload (Air)
   ```

   O gRPC fica exposto em `localhost:50052` e o health/métricas em `localhost:8082`, ou nas portas definidas em `GRPC_EXTERNAL_PORT` e `HEALTH_EXTERNAL_PORT`.

#### Opção 2: Execução local

3. Baixe as dependências e inicie o servidor. Fora do Docker, o `.env` não é carregado: as variáveis vêm do ambiente do processo, e as ausentes usam os padrões da tabela abaixo.

   ```sh
   go mod download
   go run ./cmd/server
   ```

# ⚙️ Variáveis de Ambiente

| Variável | Descrição | Padrão |
| :--- | :--- | :--- |
| `APP_ENV` | Ambiente da aplicação (`development` ou `production`). Em `production`, os logs saem em JSON. | `development` |
| `GRPC_PORT` | Porta do servidor gRPC dentro do container ou processo. | `50051` |
| `HEALTH_PORT` | Porta dos health checks (`/healthz`, `/readyz`) e das métricas Prometheus (`/metrics`). | `8081` |
| `GRPC_EXTERNAL_PORT` | Porta do host mapeada para o gRPC no Docker Compose. | `50052` |
| `HEALTH_EXTERNAL_PORT` | Porta do host mapeada para health e métricas no Docker Compose. | `8082` |
| `WORKER_POOL_SIZE` | Tamanho do pool de workers concorrentes. Com `0`, usa o número de CPUs disponíveis. | `0` |
| `KAFKA_BROKERS` | Brokers Kafka separados por vírgula. | `localhost:9092` |
| `KAFKA_GROUP_ID` | Consumer group do Kafka. | `image-processor-go` |
| `KAFKA_TOPIC_INPUT` | Tópico que recebe os pedidos de processamento. | `image.processing.requested` |
| `KAFKA_TOPIC_OUTPUT` | Tópico onde os eventos de conclusão são publicados. | `image.processing.completed` |
| `KAFKA_START_FROM_BEGINNING` | Com `true`, usa `FirstOffset`, mas só quando o consumer group ainda não tem offsets commitados. Um group existente sempre retoma do último commit. Use `false` em produção. | `false` |
| `KAFKA_DLQ_SUFFIX` | Sufixo do tópico de dead-letter, montado como `<tópico-de-entrada><sufixo>`. | `.dlq` |
| `KAFKA_MAX_DELIVERY_TRIES` | Tentativas de entrega antes de enviar a mensagem para a DLQ. | `3` |
| `KAFKA_RETRY_BACKOFF` | Atraso inicial entre tentativas; dobra a cada falha. | `500ms` |
| `PROCESS_TIMEOUT` | Timeout por mensagem. Deve exceder o p99.9 de `file_processor_duration_seconds` somado aos round-trips do S3. | `120s` |
| `STORAGE_ENDPOINT` | Endpoint do storage compatível com S3 (RustFS, MinIO, AWS). | `localhost:9000` |
| `STORAGE_ACCESS_KEY` | Chave de acesso do S3. | - |
| `STORAGE_SECRET_KEY` | Chave secreta do S3. | - |
| `STORAGE_SSL` | Usa HTTPS para falar com o storage. | `false` |
| `WEBP_QUALITY` | Qualidade da conversão para WebP (1 a 100). | `80` |
| `VIPS_MAX_CACHE` | Limite de operações no cache do libvips. | `0` |
| `VIPS_MAX_CACHE_MEM` | Limite de memória, em bytes, do cache do libvips. | `0` |

# 🤝 Contribuidores

<a href="https://github.com/gatuno-manga/file-processor/graphs/contributors">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/contributors/gatuno-manga/file-processor.svg?title=false&preset=transparent&border=false&mode=dark" /><img alt="Contribuidores" src="https://shieldcn.dev/contributors/gatuno-manga/file-processor.svg?title=false&preset=transparent&border=false&mode=light" /></picture>
</a>

# 📄 Licença

Distribuído sob a licença [GPL-3.0](LICENSE).
