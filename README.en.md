<p align="center">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/header/graph.svg?title=Gatuno+File+Processor&subtitle=Go+image+optimization+with+libvips%2C+gRPC+and+Kafka&align=left&mode=dark" /><img alt="Gatuno File Processor" src="https://shieldcn.dev/header/graph.svg?title=Gatuno+File+Processor&subtitle=Go+image+optimization+with+libvips%2C+gRPC+and+Kafka&align=left&mode=light" /></picture>
</p>

<p align="center"><img alt="Gatuno File Processor logo" src=".github/assets/logo.svg" width="96" /></p>

<p align="center"><b>English</b> · <a href="README.md">Português (BR)</a></p>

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

# 📖 About

Gatuno File Processor is the Gatuno service that processes the platform's files. It takes requests synchronously over gRPC and asynchronously through Kafka. It downloads the raw file from S3-compatible storage (MinIO, RustFS, AWS), writes the result to the target bucket, and publishes a completion event.

- **Images:** conversion to WebP with `libvips` (via `bimg`), metadata removal (EXIF/IPTC), automatic splitting of very tall images, and smaller-width variants on demand.
- **Metadata:** BlurHash, dominant color, and perceptual hash (pHash) for every image.
- **Documents:** a Kafka route for PDF and EPUB. Today PDFs pass through unchanged and EPUBs are repackaged.
- **Operations:** a worker pool with bounded concurrency, retries with backoff and a dead-letter queue on Kafka, health checks (`/healthz`, `/readyz`), and Prometheus metrics (`/metrics`).

The multi-resolution variants contract is in [docs/IMAGE_VARIANTS_INTEGRATION.md](docs/IMAGE_VARIANTS_INTEGRATION.md) (in Portuguese).

# 📋 Motivation

It was created to remove from Node the responsibility of processing the files.

# 💻 Getting Started

### Requirements

- [Docker](https://docs.docker.com/get-started/get-docker/) with Docker Compose (Docker option)
- [Go](https://go.dev/dl/) 1.23.0 or later (local execution)
- [libvips](https://www.libvips.org/install.html) with its development headers (local execution)
- An [Apache Kafka](https://kafka.apache.org/downloads) broker and S3-compatible storage, such as [MinIO](https://min.io/download), reachable from the service

### Installation

1. Clone the repository:

   ```sh
   git clone https://github.com/gatuno-manga/file-processor.git
   ```

2. Enter the project directory:

   ```sh
   cd file-processor
   ```

#### Option 1: Docker

3. Create `.env` from the example and set the Kafka and storage addresses:

   ```sh
   cp .env.example .env
   ```

4. Start the container. The Compose files use the external network `gatuno_gatuno-net`. If it does not exist yet, create it with `docker network create gatuno_gatuno-net`.

   ```sh
   make prod   # production image
   make dev    # development with hot reload (Air)
   ```

   gRPC is exposed on `localhost:50052` and health/metrics on `localhost:8082`, or on the ports set in `GRPC_EXTERNAL_PORT` and `HEALTH_EXTERNAL_PORT`.

#### Option 2: Local execution

3. Download the dependencies and start the server. Outside Docker, `.env` is not loaded: variables come from the process environment, and missing ones fall back to the defaults in the table below.

   ```sh
   go mod download
   go run ./cmd/server
   ```

# ⚙️ Environment Variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `APP_ENV` | Application environment (`development` or `production`). In `production`, logs are written as JSON. | `development` |
| `GRPC_PORT` | gRPC server port inside the container or process. | `50051` |
| `HEALTH_PORT` | Port for health checks (`/healthz`, `/readyz`) and Prometheus metrics (`/metrics`). | `8081` |
| `GRPC_EXTERNAL_PORT` | Host port mapped to gRPC in Docker Compose. | `50052` |
| `HEALTH_EXTERNAL_PORT` | Host port mapped to health and metrics in Docker Compose. | `8082` |
| `WORKER_POOL_SIZE` | Size of the concurrent worker pool. With `0`, uses the number of available CPUs. | `0` |
| `KAFKA_BROKERS` | Comma-separated Kafka brokers. | `localhost:9092` |
| `KAFKA_GROUP_ID` | Kafka consumer group. | `image-processor-go` |
| `KAFKA_TOPIC_INPUT` | Topic that receives processing requests. | `image.processing.requested` |
| `KAFKA_TOPIC_OUTPUT` | Topic where completion events are published. | `image.processing.completed` |
| `KAFKA_START_FROM_BEGINNING` | With `true`, uses `FirstOffset`, but only when the consumer group has no committed offsets yet. An existing group always resumes from its last commit. Use `false` in production. | `false` |
| `KAFKA_DLQ_SUFFIX` | Dead-letter topic suffix, built as `<input-topic><suffix>`. | `.dlq` |
| `KAFKA_MAX_DELIVERY_TRIES` | Delivery attempts before the message is sent to the DLQ. | `3` |
| `KAFKA_RETRY_BACKOFF` | Initial delay between attempts; doubles after each failure. | `500ms` |
| `PROCESS_TIMEOUT` | Per-message timeout. Must exceed the p99.9 of `file_processor_duration_seconds` plus S3 round-trips. | `120s` |
| `STORAGE_ENDPOINT` | S3-compatible storage endpoint (RustFS, MinIO, AWS). | `localhost:9000` |
| `STORAGE_ACCESS_KEY` | S3 access key. | - |
| `STORAGE_SECRET_KEY` | S3 secret key. | - |
| `STORAGE_SSL` | Uses HTTPS to talk to the storage. | `false` |
| `WEBP_QUALITY` | WebP conversion quality (1 to 100). | `80` |
| `VIPS_MAX_CACHE` | Maximum operations in the libvips cache. | `0` |
| `VIPS_MAX_CACHE_MEM` | Maximum memory, in bytes, for the libvips cache. | `0` |

# 🤝 Contributors

<a href="https://github.com/gatuno-manga/file-processor/graphs/contributors">
  <picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/contributors/gatuno-manga/file-processor.svg?title=false&preset=transparent&border=false&mode=dark" /><img alt="Contributors" src="https://shieldcn.dev/contributors/gatuno-manga/file-processor.svg?title=false&preset=transparent&border=false&mode=light" /></picture>
</a>

# 📄 License

Distributed under the [GPL-3.0](LICENSE) license.
