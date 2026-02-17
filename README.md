# NATS JetStream Demo - RingCentral to Fireflies Pipeline

A demo project simulating a real-world messaging pipeline for processing RingCentral call recordings through Fireflies.ai transcription service, powered by NATS JetStream.

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                        NATS JETSTREAM PIPELINE                          │
│                        Stream: CALLS (calls.>)                          │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  webhook-producer     checker           downloader       s3-uploader    │
│        │                 │                   │               │           │
│        ▼                 ▼                   ▼               ▼           │
│  ┌───────────┐    ┌───────────┐      ┌───────────┐   ┌───────────┐     │
│  │  calls.   │───▶│  calls.   │─────▶│  calls.   │──▶│  calls.   │     │
│  │  events   │    │  ready    │      │ downloaded │   │ uploaded  │     │
│  └───────────┘    └───────────┘      └───────────┘   └─────┬─────┘     │
│                         │                                    │          │
│                    ┌────┴────┐                               ▼          │
│                    ▼         ▼                         ┌───────────┐    │
│              ┌─────────┐ ┌────────┐                   │ Fireflies │    │
│              │  NAK +  │ │ term() │                   │ Processor │    │
│              │ backoff │ │ (DLQ)  │                   │ (uses S3  │    │
│              │ (retry) │ │        │                   │   URL)    │    │
│              └─────────┘ └────────┘                   └───────────┘    │
│                                                                          │
│  Built-in: Retry via NAK, DLQ via MaxDeliver, Rate limit via            │
│            MaxAckPending, Dedup via msgID                                │
└──────────────────────────────────────────────────────────────────────────┘
```

## Components

| Service | File | Description |
|---------|------|-------------|
| **Webhook Producer** | `webhook-producer.ts` | Simulates RingCentral webhooks |
| **Checker** | `checker.ts` | Checks if recording is ready, retries via NAK |
| **Downloader** | `downloader.ts` | Downloads audio files |
| **S3 Uploader** | `s3-uploader.ts` | Uploads to S3, produces S3 URL |
| **Fireflies Processor** | `fireflies-processor.ts` | Transcribes calls using S3 URL (slow, rate-limited) |

## Subjects (within CALLS stream)

| Subject | Purpose |
|---------|---------|
| `calls.events` | Raw webhook events from RingCentral |
| `calls.ready` | Recordings confirmed ready for download |
| `calls.downloaded` | Downloaded, ready for S3 upload |
| `calls.uploaded` | Uploaded to S3, ready for Fireflies (contains S3 URL) |

## Why NATS over Kafka?

Several features that required manual implementation with Kafka come **built-in with NATS JetStream**:

| Feature | Kafka (manual) | NATS JetStream (built-in) |
|---------|---------------|--------------------------|
| **Retries** | Re-publish to `calls-pending` topic | `msg.nak(delayMs)` - auto redelivery |
| **Dead Letter Queue** | Manual DLQ topic + publish | `MaxDeliver` + `msg.term()` |
| **Idempotency** | In-memory `Set<string>` | `msgID` deduplication window |
| **Rate Limiting** | Manual semaphore | `MaxAckPending` on consumer |
| **Offset Management** | `resolveOffset()` + `heartbeat()` | `msg.ack()` |

### Operational Advantages

| Aspect | Kafka | NATS |
|--------|-------|------|
| Docker image | ~800MB | ~20MB |
| Startup time | 10-30 seconds | <1 second |
| Memory usage | 1-2GB minimum | 50-100MB |
| Dependencies | Zookeeper/KRaft | None |

## Features Demonstrated

- **Multi-subject pipeline** - Events flow through multiple stages via a single stream
- **Retry pattern** - NATS NAK with backoff delay for automatic redelivery
- **Dead Letter handling** - MaxDeliver terminates messages after N failures
- **Sequential processing** - Fireflies waits for S3 upload to get the S3 URL
- **Rate Limiting** - MaxAckPending limits concurrent Fireflies processing
- **Idempotency** - msgID-based deduplication at the stream level
- **Durable consumers** - Messages survive restarts

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) - For running NATS
- [Bun](https://bun.sh/) - JavaScript runtime

## Installation

```bash
# Clone the repository
git clone <repo-url>
cd kafka-crash-course

# Install dependencies
bun install
```

## Running the Demo

### Quick Start (Recommended)

Run everything with a single command:

```bash
./run.sh
# or
bun run start
```

This will:
1. Check if Docker is running
2. Start NATS container if needed (<2 seconds)
3. Start all consumer services
4. Run the webhook producer to generate events
5. Handle cleanup on Ctrl+C

### Manual Setup (Alternative)

If you prefer to run services individually in separate terminals:

```bash
# Terminal 1: Start NATS
bun run docker:up

# Terminal 2: Checker (handles retries via NAK)
bun run checker

# Terminal 3: Downloader
bun run downloader

# Terminal 4: S3 Uploader
bun run s3-uploader

# Terminal 5: Fireflies Processor
CONSUMER_ID=1 bun run fireflies

# Terminal 6: Send webhook events
bun run producer
```

### Available Scripts

| Command | Description |
|---------|-------------|
| `bun run start` | Run the full pipeline (recommended) |
| `bun run docker:up` | Start NATS container |
| `bun run docker:down` | Stop NATS container |
| `bun run docker:logs` | View NATS logs |
| `bun run producer` | Run webhook producer only |
| `bun run checker` | Run checker service only |
| `bun run downloader` | Run downloader service only |
| `bun run s3-uploader` | Run S3 uploader only |
| `bun run fireflies` | Run Fireflies processor only |

## What to Observe

1. **Webhook Producer** sends 10 call events to `calls.events`
2. **Checker** receives events, NAKs messages that aren't ready (NATS redelivers automatically)
3. **Ready calls** are published to `calls.ready` and flow to Downloader
4. **Downloaded calls** go to S3 Uploader
5. **S3 Uploader** uploads and publishes S3 URL to `calls.uploaded`
6. **Fireflies** processes max 3 concurrently (MaxAckPending) using the S3 URL

## Scaling

Run multiple Fireflies processors:

```bash
# Terminal A
CONSUMER_ID=1 bun run fireflies

# Terminal B
CONSUMER_ID=2 bun run fireflies
```

NATS automatically distributes messages between consumers in the same durable consumer group.

## Configuration

| Variable | Location | Default | Description |
|----------|----------|---------|-------------|
| `NATS_URL` | all files | `localhost:4222` | NATS server URL |
| `MAX_RETRIES` | checker.ts | 5 | Max delivery attempts (MaxDeliver) |
| `RETRY_DELAY_MS` | checker.ts | 3000 | NAK delay between retries |
| `MAX_CONCURRENT` | fireflies-processor.ts | 3 | MaxAckPending (rate limit) |

## NATS Monitoring

NATS exposes a monitoring endpoint at `http://localhost:8222`:

```bash
# Server info
curl http://localhost:8222/varz

# JetStream info
curl http://localhost:8222/jsz

# All stream details
curl http://localhost:8222/jsz?streams=true

# Connection info
curl http://localhost:8222/connz
```

## Production Considerations

1. **NATS Clustering** - Run 3+ NATS nodes for HA
2. **Retry Delay** - Increase to 2 minutes for real RingCentral
3. **Max Retries** - Increase to 15 for 30-minute wait
4. **MaxAckPending** - Set to 35-38 for Fireflies (buffer below 40 limit)
5. **Metrics** - Export to Prometheus via NATS monitoring endpoint
6. **Deployment** - Railway for services, self-hosted NATS (lightweight single binary)

## Cleanup

```bash
# Stop NATS
bun run docker:down

# Remove all data (including stored messages)
docker-compose down -v
```

## License

MIT
