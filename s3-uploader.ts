import { connect } from "@nats-io/transport-node";
import { jetstream, jetstreamManager, AckPolicy } from "@nats-io/jetstream";

/**
 * S3 UPLOADER SERVICE
 * Consumes: "calls.downloaded"
 * Produces: "calls.uploaded" (with S3 URL for Fireflies)
 * Fast: 1-2 seconds per file
 *
 * Idempotency: Handled by NATS JetStream msgID deduplication
 */

const NATS_URL = process.env.NATS_URL || "localhost:4222";
const STREAM = "CALLS";
const SUBJECT_IN = "calls.downloaded";
const SUBJECT_OUT = "calls.uploaded";
const CONSUMER_NAME = "s3-uploader";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

let metrics = { uploaded: 0 };

async function simulateS3Upload(event: any): Promise<string> {
  const uploadTime = Math.random() * 1000 + 1000;
  await sleep(uploadTime);
  return `s3://my-bucket/recordings/${event.callId}.mp3`;
}

async function main() {
  const nc = await connect({ servers: NATS_URL });
  const jsm = await jetstreamManager(nc);
  const js = jetstream(nc);

  // Create durable consumer
  try {
    await jsm.consumers.info(STREAM, CONSUMER_NAME);
  } catch {
    await jsm.consumers.add(STREAM, {
      durable_name: CONSUMER_NAME,
      filter_subject: SUBJECT_IN,
      ack_policy: AckPolicy.Explicit,
    });
  }

  const consumer = await js.consumers.get(STREAM, CONSUMER_NAME);

  console.log("=".repeat(60));
  console.log("S3 UPLOADER SERVICE");
  console.log("=".repeat(60));
  console.log(`Listening: ${SUBJECT_IN} -> Producing: ${SUBJECT_OUT}`);
  console.log(`Idempotency: NATS JetStream msgID dedup\n`);

  setInterval(() => {
    console.log(`📊 Metrics: ${JSON.stringify(metrics)}`);
  }, 5000);

  const messages = await consumer.consume();

  for await (const msg of messages) {
    const event = JSON.parse(msg.string());

    console.log(`\n☁️  Uploading: ${event.callId.slice(0, 8)}...`);
    const s3Url = await simulateS3Upload(event);

    await js.publish(SUBJECT_OUT, JSON.stringify({
      ...event,
      s3Url,
      uploadedAt: new Date().toISOString(),
    }), { msgID: `uploaded-${event.callId}` });

    msg.ack();
    metrics.uploaded++;
    console.log(`   ✅ Uploaded to S3 | Total: ${metrics.uploaded}`);
  }
}

main().catch(console.error);

process.on("SIGINT", () => process.exit(0));
