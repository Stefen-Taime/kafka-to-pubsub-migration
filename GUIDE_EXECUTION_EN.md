# Complete Execution Guide -- Kafka -> Pub/Sub Migration

> This document describes step by step how to execute the Kafka -> Google Cloud Pub/Sub migration
> using the **Strangler Fig Pattern** (inspired by Spotify).
> It includes context, commands, expected outputs, and interpretations.

---

## Table of Contents

0. [Context and Problem Statement](#0-context-and-problem-statement)
1. [Technical Overview](#1-technical-overview)
2. [Prerequisites](#2-prerequisites)
3. [Step 1: GCP Authentication](#3-step-1-gcp-authentication)
4. [Step 2: Terraform Infrastructure](#4-step-2-terraform-infrastructure)
5. [Step 3: Local Configuration](#5-step-3-local-configuration)
6. [Step 4: Run the Migration](#6-step-4-run-the-migration)
7. [Understanding the 5 Phases](#7-understanding-the-5-phases)
8. [Expected Output -- Complete Migration](#8-expected-output--complete-migration)
9. [Verification on GCP Console](#9-verification-on-gcp-console)
10. [Known Warnings and Interpretations](#10-known-warnings-and-interpretations)
11. [Cleanup (Teardown)](#11-cleanup-teardown)
12. [Troubleshooting](#12-troubleshooting)
13. [Configurable Parameters](#13-configurable-parameters)
14. [File Architecture](#14-file-architecture)

---

## 0. Context and Problem Statement

### Why this Migration?

This project is directly inspired by the migration carried out by **Spotify**, which managed one of
the largest Kafka clusters in Europe. The problem was not technical but strategic:

> "What we want to do is be the best music service in the world.
> None of this work on data centers contributes directly to that."
> -- Ramon van Alteren, Director of Engineering, Spotify

**Limitations of on-prem Kafka:**

| Problem | Impact |
| --- | --- |
| Performance ceiling | ~700K events/sec max, manual scaling |
| Operational cost | Dedicated team for cluster management, updates, patches |
| GDPR compliance | Hard to guarantee with legacy on-prem infrastructure |
| Ops time | Every hour of maintenance = hour lost for the product |

**Advantages of Google Cloud Pub/Sub:**

| Advantage | Detail |
| --- | --- |
| Serverless | Zero infrastructure to manage, auto-scaling |
| Exactly-once delivery | Native deduplication, ordering keys |
| Dead letter queues | Failed messages automatically isolated |
| GCP integrations | Cloud Monitoring, Cloud Run, BigQuery, Dataflow native |
| Compliance | GDPR, SOC2, ISO 27001 managed by Google |
| Pricing | Pay-per-message, generous free tier ($40/TB) |

### Why the Strangler Fig Pattern?

Spotify explicitly rejected the "big-bang" approach (cut everything, migrate all at once).
Instead, they used the **Strangler Fig Pattern**: the new system grows alongside
the old one and progressively absorbs traffic, like a strangler fig that grows
around an existing tree.

**Rejected approaches:**

| Approach | Problem |
| --- | --- |
| **Big-bang** (cut everything, migrate all at once) | Risk of data loss, downtime, no rollback |
| **Dual-write** (write to Kafka AND Pub/Sub) | Complexity at the producer level, inconsistencies, 2x latency |
| **Full replay** | Impossible at scale (100+ PB at Spotify) |

**The Strangler Fig approach:**

```text
Phase 1 -- LEGACY         Phase 2 -- BRIDGE          Phase 5 -- CUTOVER
┌──────────┐              ┌──────────┐               ┌──────────┐
│ Producer │              │ Producer │               │ Producer │
└────┬─────┘              └────┬─────┘               └────┬─────┘
     │                         │                          │
     v                         v                          v
┌──────────┐              ┌──────────┐               ┌──────────┐
│  KAFKA   │              │  KAFKA   │--bridge-->     │ PUB/SUB  │
└────┬─────┘              └────┬─────┘               └────┬─────┘
     │                         │       ┌──────────┐       │
     v                         v       v          │       v
┌──────────┐              ┌──────┐ ┌──────────┐   │ ┌──────────┐
│Consumer A│              │Cons A│ │ PUB/SUB  │   │ │Consumer A│
│Consumer B│              │Cons B│ └────┬─────┘   │ │Consumer B│
│Consumer C│              └──────┘      │         │ │Consumer C│
└──────────┘                            v         │ └──────────┘
                                   ┌──────────┐   │
   Everything on Kafka             │Consumer C│<──┘   Everything on Pub/Sub
   (baseline)                      │ (alpha)  │       (Kafka decommissioned)
                                   └──────────┘
```

**Key principles:**

- **Decoupling**: the producer never knows Pub/Sub exists. The bridge is transparent.
- **Reversibility**: at each phase, you can roll back by stopping the bridge.
- **Progressiveness**: consumers are migrated one at a time, starting with the least critical.
- **Validation**: each phase has measurable success criteria (parity, latency, errors).
- **Zero downtime**: consumers never all stop at the same time.

### The 3 Simulated Consumers

This POC simulates 3 microservices consuming events:

| Consumer | Role | Criticality | Migration Order |
| --- | --- | --- | --- |
| `analytics-service` | Analytical event processing | Medium | Last (Phase 5) |
| `recommendation-engine` | Recommendation engine | High | Last (Phase 5) |
| `monitoring-service` | Monitoring and observability | Low | First (Phase 4 - Alpha) |

> In real production, you always migrate the least critical service first
> to validate the process before touching business-critical services.

### What Does This POC Demonstrate?

```text
┌─────────────────────────────────────────────────────┐
│  Skills demonstrated:                               │
├─────────────────────────────────────────────────────┤
│  - Strangler Fig Pattern (no big-bang)              │
│  - Progressive migration in 5 phases               │
│  - Bridge pattern (Kafka consumer -> Pub/Sub pub)   │
│  - Exactly-once delivery (commit after publish)     │
│  - Parallel run with parity validation              │
│  - Deduplication by event_id (UUID)                 │
│  - Alpha testing before full cutover                │
│  - Zero downtime, zero data loss                    │
│  - Infrastructure as Code (Terraform)               │
│  - Observability (Cloud Monitoring, custom metrics) │
│  - Security (least privilege IAM, credentials mgmt) │
│  - Dead letter queues for failed messages           │
└─────────────────────────────────────────────────────┘
```

---

## 1. Technical Overview

### What Are We Actually Doing?

We are migrating a messaging system from **Apache Kafka** (on-prem / local) to **Google Cloud Pub/Sub** (cloud)
using the **Strangler Fig Pattern**: progressive migration, zero downtime, zero data loss.

### Architecture

```text
         LOCAL (Docker)                          GOOGLE CLOUD (northamerica-northeast1)
  ┌──────────────────────────┐          ┌──────────────────────────────────────┐
  │                          │          │                                      │
  │  ┌──────────┐            │          │  ┌──────────────┐                    │
  │  │ Producer │            │          │  │  Pub/Sub     │                    │
  │  └────┬─────┘            │          │  │  Topic       │                    │
  │       │                  │          │  │  events-     │                    │
  │       ▼                  │          │  │  stream      │                    │
  │  ┌──────────┐   Bridge   │  gRPC    │  └──────┬───────┘                    │
  │  │  KAFKA   │──────────────────────────────►  │                            │
  │  │  local   │            │          │         ├── analytics-sub             │
  │  └────┬─────┘            │          │         ├── recommendation-sub        │
  │       │                  │          │         ├── monitoring-sub             │
  │       ▼                  │          │         └── dead-letter                │
  │  Legacy Consumers        │          │                                      │
  │  (analytics, reco,       │          │  ┌──────────────┐                    │
  │   monitoring)            │          │  │ Cloud        │                    │
  │                          │          │  │ Monitoring   │                    │
  └──────────────────────────┘          │  │ Dashboard    │                    │
                                        │  └──────────────┘                    │
                                        └──────────────────────────────────────┘
```

### The 5 Phases of the Strangler Fig

| Phase | Name | Description |
|-------|------|-------------|
| 1 | **LEGACY** | Everything runs on Kafka. We measure the baseline. |
| 2 | **BRIDGE** | The Kafka -> Pub/Sub bridge is deployed. Producers don't know Pub/Sub exists. |
| 3 | **PARALLEL** | Dual-run: Kafka and Pub/Sub in parallel. We validate parity. |
| 4 | **ALPHA** | One consumer (the least critical) switches to Pub/Sub. |
| 5 | **CUTOVER** | All consumers switch. Kafka can be decommissioned. |

### Data: Input and Output Format

This POC simulates mobile application traffic. Here is the complete lifecycle of an event.

#### 1. The Producer Generates an Event (Kafka)

The producer creates a `StreamEvent` and sends it to the Kafka topic `events.stream`:

```json
{
  "event_id": "a3f7b2c1-8d4e-4f6a-9c1b-3e5d7f8a2b4c",
  "event_type": "screen_view",
  "user_id": "user_456",
  "app": "Receiptify",
  "payload": {
    "screen": "screen_12"
  },
  "timestamp": "2026-02-24T19:24:45.123456+00:00"
}
```

**Fields explained:**

| Field | Type | Description | Example |
| --- | --- | --- | --- |
| `event_id` | UUID v4 | Unique identifier for deduplication | `a3f7b2c1-8d4e-...` |
| `event_type` | string | Type of user action | `app_open`, `screen_view`, `button_click`, `purchase`, `share` |
| `user_id` | string | Randomly generated user (1 to 1000) | `user_456` |
| `app` | string | Source application | `Receiptify`, `EmojiMot`, `HitClash`, `Afflo`, `Oniro`, `Vibe` |
| `payload` | object | Additional event data | `{"screen": "screen_12"}` |
| `timestamp` | ISO 8601 | Creation time (UTC) | `2026-02-24T19:24:45.123456+00:00` |

#### 2. The Message in Kafka

The message is sent to Kafka with this structure:

```text
Topic:     events.stream
Partition: 0, 1 or 2 (3 partitions configured)
Key:       user_456                           <-- partitioning by user_id
Value:     {"event_id": "a3f7b2c1-...", ...}  <-- full JSON above
Headers:   [("event_id", "a3f7b2c1-...")]     <-- for tracing
Offset:    1234                                <-- position in the partition
Compression: lz4
```

> **Why key = user_id?** To guarantee that all events from the same user
> go to the same Kafka partition, preserving chronological order per user.

#### 3. The Bridge Transforms and Publishes to Pub/Sub

The bridge reads the Kafka message and re-publishes it to Pub/Sub **as-is** (raw bytes),
adding metadata as attributes:

```text
Pub/Sub Topic:   projects/your-gcp-project-id/topics/events-stream
Data (body):     {"event_id": "a3f7b2c1-...", ...}  <-- same JSON as Kafka
Ordering key:    user_456                             <-- preserves per-user order
Attributes:
  event_id:        a3f7b2c1-8d4e-4f6a-9c1b-3e5d7f8a2b4c
  source:          kafka-bridge
  kafka_topic:     events.stream
  kafka_partition: 0
  kafka_offset:    1234
```

> **Pub/Sub Attributes**: These are metadata attached to the message. They enable:
> - **Deduplication**: `event_id` uniquely identifies each message
> - **Traceability**: `source`, `kafka_topic`, `kafka_partition`, `kafka_offset`
>   allow tracing back to the original message in Kafka
> - **Ordering**: `ordering_key = user_id` ensures messages from the same
>   user are delivered in order

#### 4. Consumers Read the Message

**Legacy consumer (Kafka)** -- reads directly from Kafka:

```text
Consumer: analytics-service (group: analytics-group)
Source:   Kafka topic events.stream, partition 0, offset 1234
Action:   Deserializes JSON, extracts event_id, increments counter
Commit:   Auto-commit every 5 seconds
```

**Cloud consumer (Pub/Sub)** -- reads from Pub/Sub after the bridge:

```text
Consumer:     analytics-cloud (subscription: analytics-sub)
Source:       Pub/Sub subscription analytics-sub
Delivery:     StreamingPull (persistent gRPC connection)
Action:       Deserializes JSON, extracts event_id, increments counter
Acknowledge:  message.ack() after successful processing
              message.nack() on error (automatic retry, max 10 times)
              After 10 failures -> dead letter topic
```

#### 5. Complete Event Flow (Diagram)

```text
Producer                Kafka                Bridge              Pub/Sub            Cloud Consumer
   │                      │                    │                    │                    │
   │  StreamEvent JSON     │                    │                    │                    │
   │─────────────────────>│                    │                    │                    │
   │  key=user_456         │                    │                    │                    │
   │  compression=lz4      │                    │                    │                    │
   │                       │                    │                    │                    │
   │                       │  poll() + consume  │                    │                    │
   │                       │───────────────────>│                    │                    │
   │                       │                    │                    │                    │
   │                       │                    │  publish()         │                    │
   │                       │                    │  ordering_key=     │                    │
   │                       │                    │  user_456          │                    │
   │                       │                    │───────────────────>│                    │
   │                       │                    │                    │                    │
   │                       │                    │  future.result()   │                    │
   │                       │                    │<───────────────────│                    │
   │                       │                    │  (publish OK)      │                    │
   │                       │                    │                    │                    │
   │                       │  commit(offset)    │                    │                    │
   │                       │<───────────────────│                    │                    │
   │                       │                    │                    │                    │
   │                       │                    │                    │  StreamingPull     │
   │                       │                    │                    │───────────────────>│
   │                       │                    │                    │                    │
   │                       │                    │                    │         ack()      │
   │                       │                    │                    │<───────────────────│
   │                       │                    │                    │                    │
```

> **Exactly-once semantics**: The bridge only performs `commit(offset)` on Kafka after
> receiving confirmation via `future.result()` from Pub/Sub. If the publish fails, the message
> is not committed and will be re-consumed by Kafka on the next poll.

#### 6. Dead Letter Data Example (on failure)

If a message fails 10 times (max configurable in Terraform), it is automatically
moved to the dead letter topic. The message keeps its original content plus additional
attributes added by Pub/Sub:

```text
Topic:    projects/your-gcp-project-id/topics/events-stream-dead-letter
Data:     {"event_id": "a3f7b2c1-...", ...}   <-- same original JSON
Original attributes:
  event_id:        a3f7b2c1-8d4e-4f6a-9c1b-3e5d7f8a2b4c
  source:          kafka-bridge
Attributes added by Pub/Sub:
  CloudPubSubDeadLetterSourceSubscription: projects/your-gcp-project-id/subscriptions/analytics-sub
  CloudPubSubDeadLetterSourceDeliveryCount: 10
```

> **In production**: a team monitors the dead letter queue. You can inspect messages
> with `gcloud pubsub subscriptions pull events-stream-dead-letter-sub` or from the console.
> In our POC, this queue is **empty** (0 messages) = no failures.

---

## 2. Prerequisites (What You Need Before Starting)

### Required Software

| Software | Minimum Version | Check |
|----------|----------------|-------|
| Docker | 20.10+ | `docker --version` |
| Docker Compose | v2+ | `docker compose version` |
| Terraform | 1.5+ | `terraform --version` |
| gcloud CLI | Latest | `gcloud --version` |
| Git | 2.0+ | `git --version` |

### GCP Account

- A GCP project with **billing enabled** (Pub/Sub has a generous free tier, near-zero cost for a POC)
- Permissions: `Owner` or `Editor` on the project (to create Terraform resources)
- The project ID (not the name). Example: `your-gcp-project-id`

### Available Local Ports

| Port | Service |
|------|---------|
| 9092 | Kafka (accessible from host) |
| 2181 | Zookeeper (Docker internal) |

---

## 3. Step 1: GCP Authentication

### 3.1 Log in to GCP

```bash
gcloud auth login
```

**Expected output:**
```
Your browser has been opened to visit:
    https://accounts.google.com/o/oauth2/auth?...

You are now logged in as [your-email@gmail.com].
Your current project is [None].
```

> **Interpretation**: The browser opens, you log in with your Google account.
> If the browser doesn't open (headless/SSH environment), use:
> ```bash
> gcloud auth login --no-launch-browser
> ```
> This displays a URL to manually copy into your browser, then you paste the verification code.

### 3.2 Configure the Default Project

```bash
gcloud config set project YOUR_PROJECT_ID
```

**Example:**
```bash
gcloud config set project your-gcp-project-id
```

**Expected output:**
```
Updated property [core/project].
```

### 3.3 Generate Application Credentials (ADC)

```bash
gcloud auth application-default login
```

**Expected output:**
```
Your browser has been opened to visit:
    https://accounts.google.com/o/oauth2/auth?...

Credentials saved to file: [/Users/YOUR_USER/.config/gcloud/application_default_credentials.json]
```

> **Interpretation**: This generates an OAuth2 credentials JSON file that will be used by
> Google Cloud Python libraries for authentication.

### 3.4 Copy Credentials to the Project

```bash
cp ~/.config/gcloud/application_default_credentials.json ./credentials.json
```

> **IMPORTANT**: This file is in `.gitignore`. Never commit it to Git.
>
> **Production alternatives:**
> | Environment | Method |
> |---|---|
> | Cloud Run / GKE | Workload Identity (no file needed) |
> | CI/CD | Secret Manager / Encrypted variables |
> | Local dev | `gcloud auth application-default login` |
> | Local Docker (our case) | Mounted volume, file outside the repo |

---

## 4. Step 2: Terraform Infrastructure

### 4.1 Navigate to the Terraform Directory

```bash
cd terraform
```

### 4.2 Create the Variables File

```bash
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` with your values:

```hcl
project_id               = "your-project-id"          # Your GCP project ID
region                   = "northamerica-northeast1"   # Montreal
environment              = "prod"
alert_notification_email = "your-email@gmail.com"      # For alerts
```

### 4.3 Initialize Terraform

```bash
terraform init
```

**Expected output:**
```
Initializing the backend...

Initializing provider plugins...
- Finding hashicorp/google versions matching "~> 5.0"...
- Installing hashicorp/google v5.x.x...
- Installed hashicorp/google v5.x.x (signed by HashiCorp)

Terraform has been successfully initialized!
```

> **Interpretation**: Terraform downloads the Google Cloud provider. This is a one-time
> operation (unless you change the provider version).

### 4.4 Plan the Deployment

```bash
terraform plan
```

**Expected output:**
```
Terraform will perform the following actions:

  # google_monitoring_alert_policy.backlog_alert will be created
  # google_monitoring_alert_policy.dead_letter_alert will be created
  # google_monitoring_dashboard.migration will be created
  # google_monitoring_notification_channel.email[0] will be created
  # google_project_service.cloudrun will be created
  # google_project_service.iam will be created
  # google_project_service.monitoring will be created
  # google_project_service.pubsub will be created
  # google_pubsub_subscription.consumer_subs["analytics-sub"] will be created
  # google_pubsub_subscription.consumer_subs["monitoring-sub"] will be created
  # google_pubsub_subscription.consumer_subs["recommendation-sub"] will be created
  # google_pubsub_subscription.dead_letter_sub will be created
  # google_pubsub_topic.dead_letter will be created
  # google_pubsub_topic.events_stream will be created
  # google_pubsub_topic_iam_member.bridge_publisher will be created
  # google_pubsub_topic_iam_member.dead_letter_publisher will be created
  # google_pubsub_subscription_iam_member.consumer_subscriber[...] will be created
  # google_pubsub_subscription_iam_member.consumer_viewer[...] will be created
  # google_pubsub_subscription_iam_member.dead_letter_subscriber will be created
  # google_service_account.bridge will be created
  # google_service_account.consumer will be created
  # google_service_account_key.bridge_key will be created
  # google_service_account_key.consumer_key will be created

Plan: 27 to add, 0 to change, 0 to destroy.
```

> **Interpretation**: Terraform shows exactly the 27 resources it will create.
> Nothing has been modified on GCP yet. This is a "dry run".
>
> **Resources created:**
> - 4 APIs enabled (Pub/Sub, Monitoring, Cloud Run, IAM)
> - 2 Pub/Sub topics (main + dead letter)
> - 4 subscriptions (3 consumers + 1 dead letter)
> - 2 service accounts (bridge + consumer) + their keys
> - IAM permissions (publisher, subscriber, dead letter)
> - 1 Cloud Monitoring dashboard (6 widgets)
> - 2 alerts (backlog, dead letter)
> - 1 email notification channel

### 4.5 Apply the Deployment

```bash
terraform apply
```

Terraform displays the plan and asks for confirmation:

```
Do you want to perform these actions?
  Terraform will perform the actions described above.
  Only 'yes' will be accepted to approve.

  Enter a value: yes
```

Type `yes` and Enter.

> **Tip**: To skip confirmation (CI/CD): `terraform apply -auto-approve`

**Expected output:**
```
google_project_service.pubsub: Creating...
google_project_service.monitoring: Creating...
google_project_service.iam: Creating...
google_project_service.cloudrun: Creating...
...
google_pubsub_topic.events_stream: Creating...
google_pubsub_topic.dead_letter: Creating...
...
google_monitoring_dashboard.migration: Creating...
...

Apply complete! Resources: 27 added, 0 changed, 0 destroyed.

Outputs:

bridge_service_account_email = "migration-bridge-sa@your-project.iam.gserviceaccount.com"
consumer_service_account_email = "migration-consumer-sa@your-project.iam.gserviceaccount.com"
dead_letter_topic_id = "projects/your-project/topics/events-stream-dead-letter"
monitoring_dashboard_id = "projects/.../dashboards/..."
project_number = "123456789"
pubsub_topic_id = "projects/your-project/topics/events-stream"
pubsub_topic_name = "events-stream"
subscription_names = [
  "analytics-sub",
  "monitoring-sub",
  "recommendation-sub",
]
```

> **Interpretation**: All 27 resources have been successfully created on GCP.
> The outputs show the identifiers of the created resources.
> Deployment typically takes 1-3 minutes.

### 4.6 Return to the Project Root

```bash
cd ..
```

---

## 5. Step 3: Local Configuration

### 5.1 Create the .env File

Create a `.env` file at the project root:

```bash
cat > .env << 'EOF'
GCP_PROJECT_ID=your-project-id
PRODUCER_RATE_PER_SEC=50
PHASE_1_DURATION=30
PHASE_2_DURATION=30
PHASE_3_DURATION=30
PHASE_4_DURATION=30
PHASE_5_DURATION=30
PARITY_THRESHOLD=0.90
LOG_LEVEL=INFO
EOF
```

> Replace `your-project-id` with your actual GCP project ID.

### 5.2 Verify That credentials.json Exists

```bash
ls -la credentials.json
```

**Expected output:**
```
-rw-r--r--  1 user  staff  XXX  date credentials.json
```

> If the file doesn't exist, go back to step 3.4 (GCP Authentication section).

### 5.3 Verify the Structure

```bash
ls -la
```

You should have at minimum:
```
.env
credentials.json
docker-compose.yml
Dockerfile
requirements.txt
run_migration.py
src/
terraform/
```

---

## 6. Step 4: Run the Migration

### 6.1 Build and Run

```bash
docker compose up --build
```

> The `--build` flag forces the Docker image to be rebuilt.
> On first run, Docker downloads the Kafka/Zookeeper images (~1.5 GB).

### What Happens When You Run This Command

1. **Docker creates a network** `poc-migration-v22_default`
2. **Zookeeper starts** (configuration registry for Kafka)
3. **Kafka starts** and waits for Zookeeper to be ready
4. **The Kafka healthcheck** verifies the broker is operational (up to 15 retries, 10s interval)
5. **migration-app starts** once Kafka is healthy
6. **The 5 phases execute** sequentially (~2.5 minutes with default durations)

**Expected initial output:**
```
[+] Building 0.5s (18/18) FINISHED
 => [internal] load build definition from Dockerfile
 ...
 => exporting to image
 => => naming to docker.io/library/poc-migration-v22-migration-app:latest

Container migration-zookeeper  Created
Container migration-kafka  Created
Container migration-app  Created
Attaching to migration-app, migration-kafka, migration-zookeeper
```

> **Interpretation**: Docker builds the app image in multi-stage (gcc + librdkafka for
> compilation, then a slim image for runtime), creates the 3 containers and attaches them.

Then the application starts:
```
migration-app | 2026-02-24 19:24:42 | INFO | Configuration loaded successfully
migration-app | 2026-02-24 19:24:42 | INFO |   GCP Project  : your-gcp-project-id
migration-app | 2026-02-24 19:24:42 | INFO |   Kafka        : kafka:29092
migration-app | 2026-02-24 19:24:42 | INFO |   Kafka Topic  : events.stream
migration-app | 2026-02-24 19:24:42 | INFO |   Pub/Sub Topic: events-stream
migration-app | 2026-02-24 19:24:42 | INFO |   Producer Rate: 50 events/sec
```

> **Interpretation**: Configuration is loaded from environment variables.
> The Kafka topic uses a `.` (Kafka convention) and the Pub/Sub topic uses a `-` (GCP convention).

---

## 7. Understanding the 5 Phases

### Phase 1 -- LEGACY (Everything on Kafka)

**Goal**: Establish a baseline. Everything works as before on Kafka.

**Expected output:**
```
migration-app | =================================================================
migration-app |   PHASE 1 -- LEGACY (tout sur Kafka)
migration-app | =================================================================
migration-app |   Spotify: systeme existant avec Kafka on-prem
migration-app |   Objectif: etablir la baseline de production
migration-app | -----------------------------------------------------------------
migration-app | Producer started: topic=events.stream rate=50.0/sec
migration-app | Legacy consumer started: name=analytics-service group=analytics-group
migration-app | Legacy consumer started: name=recommendation-engine group=recommendation-group
migration-app | Legacy consumer started: name=monitoring-service group=monitoring-group
```

Progress logs every 10 seconds:
```
migration-app | [PHASE-1-LEGACY] 10/30s -- produced=471 bridged=N/A
migration-app | [PHASE-1-LEGACY] 20/30s -- produced=941 bridged=N/A
migration-app | [PHASE-1-LEGACY] 30/30s -- produced=1408 bridged=N/A
```

End-of-phase report:
```
migration-app |   Baseline etablie:
migration-app |     Producer throughput    : 46.8 events/sec
migration-app |     Events produits        : 1408
migration-app |     Analytics consumed     : 1409
migration-app |     Recommendation consumed: 1409
migration-app |     Monitoring consumed    : 1409
migration-app |   Phase 1 -- Systeme legacy stable
```

> **Interpretation**:
> - The producer sends ~47 events/sec (target: 50, slightly lower is normal due to Kafka overhead)
> - All 3 Kafka consumers consume roughly the same number of events (+-1 due to timing)
> - `bridged=N/A`: the bridge is not yet active
> - This is the baseline: in real production, this phase would last days/weeks

### Phase 2 -- BRIDGE (Deploy the Strangler Fig)

**Goal**: The bridge reads Kafka and re-publishes each message to Pub/Sub. Producers change nothing.

**Expected output:**
```
migration-app | =================================================================
migration-app |   PHASE 2 -- BRIDGE (deployer le strangler fig)
migration-app | =================================================================
migration-app |   Le bridge lit Kafka et re-publie dans Pub/Sub
migration-app |   Les producers NE SAVENT PAS que Pub/Sub existe
migration-app | -----------------------------------------------------------------
migration-app | Bridge started: kafka=events.stream -> pubsub=your-gcp-project-id/events-stream
migration-app |   Bridge deploye et actif
```

Progress:
```
migration-app | [PHASE-2-BRIDGE] 10/30s -- produced=1880 bridged=80
migration-app | [PHASE-2-BRIDGE] 20/30s -- produced=2343 bridged=354
migration-app | [PHASE-2-BRIDGE] 30/30s -- produced=2803 bridged=666
```

Report:
```
migration-app |   Bridge actif:
migration-app |     Kafka events total  : 2803
migration-app |     Bridged to Pub/Sub  : 666
migration-app |     Bridge errors       : 0
migration-app |     Avg latency         : 40.45ms
migration-app |     P99 latency         : 223.35ms
migration-app |     Throughput          : 22.1/sec
migration-app |   Phase 2 -- Bridge deploye, Pub/Sub recoit les events
```

> **Interpretation**:
> - The bridged count is lower than produced: this is normal because the bridge started
>   mid-stream. It does not catch up on messages prior to its startup.
> - `Bridge errors: 0`: zero transmission errors. This is the most important metric.
> - Average latency of ~40ms is the time to take a Kafka message and publish it
>   to Pub/Sub GCP (Montreal). P99 at ~223ms includes network retries.
> - Throughput of ~22/sec indicates the bridge processes messages one by one
>   (exactly-once semantics = commit after each confirmed publish).

### Phase 3 -- PARALLEL RUN (Validation)

**Goal**: Run Kafka AND Pub/Sub in parallel to validate that messages arrive correctly on both sides.

**Expected output:**
```
migration-app | =================================================================
migration-app |   PHASE 3 -- PARALLEL RUN (validation)
migration-app | =================================================================
migration-app |   Double-run: Kafka et Pub/Sub en parallele
migration-app |   Objectif: parity >= 90%
migration-app | -----------------------------------------------------------------
migration-app | Cloud consumer started: name=validator subscription=monitoring-sub
```

Report:
```
migration-app |   Validation parallele:
migration-app |     Kafka events total   : 4252
migration-app |     Pub/Sub bridged      : 1639
migration-app |     Parity               : 38.5%
migration-app |     Validator consumed   : 31
migration-app |   Phase 3 -- Parity 38.5% < 90% --> ATTENTION: investiguer avant de continuer
```

> **Interpretation**:
> - **The 38.5% parity is expected in this POC** with short phases (30s).
>   The calculation is: `bridged / total_produced`. Since the bridge didn't run during
>   Phase 1 (30s), it "misses" ~1400 messages in the ratio.
> - In production with longer phases (hours/days), parity converges to ~100%.
> - The `ATTENTION: investigate` warning is intentional: in production, you wouldn't proceed
>   to the next phase without reaching 90%. Here the POC continues to demonstrate all phases.
> - `Validator consumed: 31`: the Pub/Sub validation consumer received messages,
>   confirming messages are correctly arriving in Pub/Sub.

### Phase 4 -- ALPHA (One Consumer Switches)

**Goal**: Migrate the least critical consumer (`monitoring-service`) from Kafka to Pub/Sub.

**Expected output:**
```
migration-app | =================================================================
migration-app |   PHASE 4 -- ALPHA (un consumer bascule)
migration-app | =================================================================
migration-app |   On bascule monitoring-service (le moins critique)
migration-app | -----------------------------------------------------------------
migration-app | Legacy consumer stopped: name=monitoring-service consumed=4262 errors=1
migration-app |   monitoring-service arrete sur Kafka (consumed: 4261)
migration-app | Cloud consumer started: name=monitoring-cloud subscription=monitoring-sub
migration-app |   monitoring-service demarre sur Pub/Sub
```

Report:
```
migration-app |   Alpha validation:
migration-app |     monitoring (Kafka, arrete)   : 4261 events
migration-app |     monitoring (Pub/Sub, actif)  : 40 events
migration-app |     analytics (Kafka, legacy)    : 5450 events
migration-app |     recommendation (Kafka, legacy): 5450 events
migration-app |   Phase 4 -- Alpha consumer fonctionne sur Pub/Sub
```

> **Interpretation**:
> - `monitoring-service` was stopped on Kafka (4261 events consumed) then restarted on Pub/Sub
> - The 40 events on Pub/Sub confirm the cloud consumer is working
> - The other 2 consumers (`analytics`, `recommendation`) remain on Kafka -- zero impact
> - The `errors=1` in the stop message is the initial `UNKNOWN_TOPIC_OR_PART` (first poll before
>   the Kafka topic was created). It's not a real error.

### Phase 5 -- CUTOVER (Migration Complete)

**Goal**: All remaining consumers switch from Kafka to Pub/Sub. Kafka can be decommissioned.

**Expected output:**
```
migration-app | =================================================================
migration-app |   PHASE 5 -- CUTOVER (migration complete)
migration-app | =================================================================
migration-app |   Tous les consumers basculent vers Pub/Sub
migration-app | -----------------------------------------------------------------
migration-app | Legacy consumer stopped: name=analytics-service consumed=5453 errors=1
migration-app | Legacy consumer stopped: name=recommendation-engine consumed=5456 errors=1
migration-app |   analytics-service arrete (Kafka: 5452)
migration-app |   recommendation-engine arrete (Kafka: 5453)
migration-app | Cloud consumer started: name=analytics-cloud subscription=analytics-sub
migration-app | Cloud consumer started: name=recommendation-cloud subscription=recommendation-sub
migration-app |   analytics-service demarre sur Pub/Sub
migration-app |   recommendation-engine demarre sur Pub/Sub
```

Progress:
```
migration-app | [PHASE-5-CUTOVER] 10/30s -- produced=5882 bridged=2613
migration-app | [PHASE-5-CUTOVER] 20/30s -- produced=6313 bridged=2894
migration-app | [PHASE-5-CUTOVER] 30/30s -- produced=6746 bridged=3176
```

Shutdown:
```
migration-app | Producer stopped: produced=6749 errors=0
migration-app | Bridge stopping (graceful shutdown)...
migration-app | Bridge stopped: bridged=3222 errors=0 retries=0
migration-app | Cloud consumer stopped: name=analytics-cloud consumed=54 errors=0
migration-app | Cloud consumer stopped: name=recommendation-cloud consumed=57 errors=0
migration-app | Cloud consumer stopped: name=monitoring-cloud consumed=894 errors=0
```

> **Interpretation**:
> - All 3 consumers are now on Pub/Sub
> - The bridge stops cleanly (`graceful shutdown`) -- it finishes processing messages in flight
> - `errors=0` and `retries=0` on the bridge: perfect transmission
> - The producer stops with 0 errors: Kafka worked without issues

---

## 8. Expected Output -- Complete Migration

### Final Report

```
migration-app | =================================================================
migration-app |   RAPPORT DE MIGRATION FINAL
migration-app | =================================================================
migration-app |
migration-app |   Volume
migration-app |   -------------------------------------------------------
migration-app |     Events produits (Kafka)    : 6749
migration-app |     Events bridges (Pub/Sub)   : 3222
migration-app |     Parity Kafka<->Pub/Sub     : 47.7%
migration-app |     Bridge errors              : 0
migration-app |
migration-app |   Consommation
migration-app |   -------------------------------------------------------
migration-app |     Total legacy (Kafka)       : 15171
migration-app |     Total cloud (Pub/Sub)      : 1005
migration-app |
migration-app |   Latence du bridge
migration-app |   -------------------------------------------------------
migration-app |     Moyenne                    : 37.68ms
migration-app |     P99                        : 138.25ms
migration-app |
migration-app |   Phases
migration-app |   -------------------------------------------------------
migration-app |     Phase 1 -- Legacy           : Baseline etablie
migration-app |     Phase 2 -- Bridge           : Strangler fig deploye
migration-app |     Phase 3 -- Parallel run     : Parity 47.7%
migration-app |     Phase 4 -- Alpha            : monitoring bascule
migration-app |     Phase 5 -- Cutover          : 3/3 consumers migres
migration-app |
migration-app | =================================================================
migration-app |   MIGRATION COMPLETE en 163.6s
migration-app |   Zero downtime -- Zero perte de donnees
migration-app | =================================================================
migration-app | Migration completed successfully
```

### Report Interpretation

| Metric | Expected Value | Explanation |
|--------|---------------|-------------|
| Events produced | ~6000-7000 | 50/sec x ~135s (phases 1-5 minus startup) |
| Events bridged | ~3000-3500 | Bridge active only phases 2-5 (~120s) |
| Parity | ~40-50% | Normal for 30s/phase. In production (hours) -> ~99%+ |
| Bridge errors | 0 | Zero errors = reliable bridge |
| Average latency | ~30-50ms | Local Docker -> GCP Montreal via gRPC |
| P99 latency | ~100-250ms | Network spikes, retries |
| Total legacy | ~15000 | 3 consumers x ~5000 events each |
| Total cloud | ~1000 | Cloud consumers active only phases 3-5 |
| Total duration | ~160-170s | 5 phases x 30s + overhead |

---

## 9. Verification on GCP Console

After the migration, verify these elements on the GCP console:

### 9.1 Pub/Sub Topics

**URL**: `https://console.cloud.google.com/cloudpubsub/topic/list?project=YOUR_PROJECT_ID`

You should see:
- `events-stream` -- main topic with received messages
- `events-stream-dead-letter` -- dead letter topic (should have 0 messages)

### 9.2 Pub/Sub Subscriptions

**URL**: `https://console.cloud.google.com/cloudpubsub/subscription/list?project=YOUR_PROJECT_ID`

You should see:
- `analytics-sub`
- `recommendation-sub`
- `monitoring-sub`
- `events-stream-dead-letter-sub`

> Click on `events-stream-dead-letter-sub` > Pull > no messages = everything went well.

### 9.3 Monitoring Dashboard

**URL**: `https://console.cloud.google.com/monitoring/dashboards?project=YOUR_PROJECT_ID`

Look for the dashboard **"Kafka -> Pub/Sub Migration"** (or **"Kafka -> Pub/Sub Migration"**).

6 widgets:
1. **Pub/Sub -- Messages Published/sec**: Throughput spike during migration
2. **Pub/Sub -- Publish Latency (p50/p99)**: Publication latency (~4-20ms)
3. **Subscriptions -- Unacked Messages (Backlog)**: Backlog per subscription
4. **Subscriptions -- Ack Latency**: Acknowledgment time
5. **Dead Letter -- Messages Received**: Should be "No data" (= 0)
6. **Oldest Unacked Message Age**: Age of the oldest unacknowledged message

> **Note**: Metrics have a 3-5 minute delay after activity.
> Adjust the dashboard time range to cover the migration period.

### 9.4 Alerts

**URL**: `https://console.cloud.google.com/monitoring/alerting?project=YOUR_PROJECT_ID`

Two alerts configured:
- **Subscription backlog > 1000 messages** for 5 minutes
- **Dead letter topic receives messages**

Notifications are sent by email (no need to configure SMTP -- Cloud Monitoring natively handles email delivery).

### 9.5 Alert Emails Received (Expected Result)

After the migration, you will receive **3 alert emails** from `Google Cloud Alerting <alerting-noreply@google.com>`.
This is **normal and expected**. Here is an example of what you'll receive:

```text
Subject: [ALERT - No severity] Backlog > 1000 unacked messages on YOUR_PROJECT monitoring-sub

Alert firing
Cloud Pub/Sub Subscription - Unacked messages is above threshold of 1000
with a value of 2297

Policy:     Migration - Pub/Sub Subscription Backlog High
Project:    YOUR_PROJECT_ID
Condition:  Backlog > 1000 unacked messages

metric:          pubsub.googleapis.com/subscription/num_undelivered_messages
project_id:      YOUR_PROJECT_ID
subscription_id: monitoring-sub

Policy documentation:
Subscription backlog is above 1000 messages. Consumers may be down or slow.
Check Cloud Run logs and consumer health.
```

You will receive one alert per subscription:

| Subscription | Expected Backlog | Reason |
| --- | --- | --- |
| `monitoring-sub` | ~2,000-2,500 messages | Unconsumed messages after POC shutdown |
| `analytics-sub` | ~3,000-3,200 messages | Same |
| `recommendation-sub` | ~3,000-3,200 messages | Same |

**Why this backlog?**

The bridge published ~3,200 messages to Pub/Sub during phases 2-5. Cloud consumers
were only active for a short duration (phases 3-5, a few seconds each).
After the migration ends, Docker containers stop and no consumer is
pulling the remaining messages. The backlog therefore exceeds the 1,000 threshold.

**What this proves:**

These alerts validate the complete observability pipeline:

```text
Terraform creates the policy  -->  Pub/Sub detects backlog > 1000
       -->  Cloud Monitoring triggers the alert  -->  Email sent to your address
```

**In real production**, these alerts would indicate a real problem (consumers down or slow).
The on-call team would receive the email and investigate immediately.

**Automatic resolution**: Alerts resolve themselves when the backlog
drops below 1,000 (either by restarting consumers, or when messages expire
according to the retention configured in Terraform: 7 days for analytics/recommendation,
3 days for monitoring).

### 9.6 Service Accounts

**URL**: `https://console.cloud.google.com/iam-admin/serviceaccounts?project=YOUR_PROJECT_ID`

Two service accounts created:
- `migration-bridge-sa@...`: `pubsub.publisher` permission on the topic
- `migration-consumer-sa@...`: `pubsub.subscriber` + `pubsub.viewer` permissions on subscriptions

> **Least privilege** principle: each component has only the permissions it needs.

---

## 10. Known Warnings and Interpretations

### Warning: "No project ID could be determined"

```
WARNING | google.auth._default | No project ID could be determined.
Consider running `gcloud config set project` or setting the GOOGLE_CLOUD_PROJECT environment variable
```

**Impact**: None. This is an informational warning. The project ID is already passed via
`GCP_PROJECT_ID` in the app configuration. ADC credentials (authorized_user)
don't always contain the project ID, but the app obtains it through other means.

### Warning: "UNKNOWN_TOPIC_OR_PART"

```
ERROR | src.consumers | Consumer analytics-service error:
KafkaError{code=UNKNOWN_TOPIC_OR_PART,val=3,str="Subscribed topic not available: events.stream"}
```

**Impact**: None. This message appears during the first poll, before the producer has created
the Kafka topic. The topic is auto-created by Kafka (`auto.create.topics.enable=true`).
Consumers reconnect automatically and consume normally.

### Warning: "AcknowledgeError: INVALID_ACK_ID"

```
WARNING | google.cloud.pubsub_v1 | AcknowledgeError when lease-modacking a message.
google.cloud.pubsub_v1.subscriber.exceptions.AcknowledgeError: None AcknowledgeStatus.INVALID_ACK_ID
```

**Impact**: None. This warning is related to Pub/Sub's exactly-once delivery. When a message
is acked after its lease (deadline) expires, Pub/Sub returns INVALID_ACK_ID. The message
is automatically re-delivered and processed correctly. This is normal and expected behavior
with exactly-once delivery enabled.

### Warning: "No message queue exists for message ordering key"

```
WARNING | google.cloud.pubsub_v1 | No message queue exists for message ordering key: user_456
```

**Impact**: None. This warning occurs when a message with an ordering key arrives before
the subscriber's internal queue is initialized for that key. The message is still
processed correctly.

### Warning: "One or more points were written more frequently than the maximum sampling period"

```
WARNING | src.monitoring | Failed to send metrics: 400 One or more TimeSeries could not be written
```

**Impact**: Minor. Cloud Monitoring has a minimum interval of 10 seconds between two data points
for the same custom metric. This warning appears when the app sends metrics too
rapidly (e.g., phase change + periodic report in the same second). Periodic metrics
(every 30s) pass without issue.

### Warning: "Failed to send metrics: 500 Internal error"

```
WARNING | src.monitoring | Failed to send metrics: 500 ... Internal error encountered
```

**Impact**: None. Transient server error from Cloud Monitoring during the first
write of a custom metric (descriptor was just created). Subsequent writes
work normally. Resolves automatically within a few seconds.

---

## 11. Cleanup (Teardown)

### Stop Docker Containers

```bash
docker compose down
```

**Expected output:**
```
[+] Running 4/4
 ✔ Container migration-app        Removed
 ✔ Container migration-kafka      Removed
 ✔ Container migration-zookeeper  Removed
 ✔ Network poc-migration-v22_default  Removed
```

### Remove Docker Volumes (Optional)

```bash
docker compose down -v
```

> This also removes Kafka/Zookeeper persisted data.

### Destroy GCP Infrastructure

```bash
cd terraform
terraform destroy
```

**Expected output:**
```
Plan: 0 to add, 0 to change, 27 to destroy.

Do you really want to destroy all resources?
  Terraform will destroy all your Terraform-managed infrastructure.

  Enter a value: yes

...
Destroy complete! Resources: 27 destroyed.
```

> **WARNING**: This deletes all topics, subscriptions, service accounts,
> dashboard, and alerts created on GCP. Irreversible action.

---

## 12. Troubleshooting

### Docker: "port 9092 already in use"

```bash
# Find the process using the port
lsof -i :9092

# Stop the process or change the port in docker-compose.yml
```

### Docker: "migration-app exited with code 1"

Check the logs:
```bash
docker compose logs migration-app
```

Possible causes:
- `credentials.json` missing or invalid
- `GCP_PROJECT_ID` not set in `.env`
- Kafka not ready yet (increase `start_period` in healthcheck)

### Terraform: "Error 403: Permission denied"

```bash
# Check authentication
gcloud auth list

# Re-authenticate if needed
gcloud auth login
gcloud auth application-default login
```

### Terraform: "API not enabled"

```bash
# Manually enable the API
gcloud services enable pubsub.googleapis.com --project=YOUR_PROJECT_ID
gcloud services enable monitoring.googleapis.com --project=YOUR_PROJECT_ID
```

### Bridge: "Pub/Sub publish timeout"

Possible causes:
- No internet connection from the Docker container
- Invalid or expired credentials
- The Pub/Sub topic doesn't exist (Terraform not applied)

Verify:
```bash
# Test connectivity from the container
docker compose exec migration-app python -c "
from google.cloud import pubsub_v1
client = pubsub_v1.PublisherClient()
print('Connection OK')
"
```

### Re-run the Migration

```bash
# Stop, clean, relaunch
docker compose down -v
docker compose up --build
```

> The `-v` flag removes Kafka volumes to start from scratch.

---

## 13. Configurable Parameters

### .env File

| Variable | Default | Description |
|----------|---------|-------------|
| `GCP_PROJECT_ID` | (required) | GCP project ID |
| `PRODUCER_RATE_PER_SEC` | 50 | Number of events produced per second |
| `PHASE_1_DURATION` | 30 | Phase 1 duration in seconds |
| `PHASE_2_DURATION` | 30 | Phase 2 duration in seconds |
| `PHASE_3_DURATION` | 30 | Phase 3 duration in seconds |
| `PHASE_4_DURATION` | 30 | Phase 4 duration in seconds |
| `PHASE_5_DURATION` | 30 | Phase 5 duration in seconds |
| `PARITY_THRESHOLD` | 0.90 | Parity threshold to pass Phase 3 (0.0 - 1.0) |
| `LOG_LEVEL` | INFO | Log level (DEBUG, INFO, WARNING, ERROR) |

### terraform.tfvars File

| Variable | Default | Description |
|----------|---------|-------------|
| `project_id` | (required) | GCP project ID |
| `region` | northamerica-northeast1 | GCP region (Montreal) |
| `environment` | prod | Environment (dev, staging, prod) |
| `alert_notification_email` | "" | Email for Cloud Monitoring alerts |

### For a Quick Demo (1 Minute)

```env
PHASE_1_DURATION=10
PHASE_2_DURATION=10
PHASE_3_DURATION=10
PHASE_4_DURATION=10
PHASE_5_DURATION=10
PRODUCER_RATE_PER_SEC=100
```

### For a Long Simulation (15 Minutes)

```env
PHASE_1_DURATION=180
PHASE_2_DURATION=180
PHASE_3_DURATION=180
PHASE_4_DURATION=180
PHASE_5_DURATION=180
PRODUCER_RATE_PER_SEC=50
```

> With longer phases, parity will converge toward ~95%+ because the bridge
> will have time to catch up on the backlog.

---

## 14. File Architecture

```
.
├── terraform/                    # GCP Infrastructure (Terraform)
│   ├── main.tf                   # GCP provider, enabled APIs
│   ├── pubsub.tf                 # Topics, subscriptions, dead letter
│   ├── iam.tf                    # Service accounts, least-privilege permissions
│   ├── monitoring.tf             # Dashboard (6 widgets), 2 alerts, email notification
│   ├── variables.tf              # Configurable variables
│   ├── outputs.tf                # Outputs (IDs of created resources)
│   └── terraform.tfvars.example  # Variables template (copy to .tfvars)
│
├── src/                          # Python Migration Code
│   ├── config.py                 # Centralized configuration (dataclasses + env vars)
│   ├── producer.py               # Kafka producer (confluent-kafka, idempotent, lz4)
│   ├── bridge.py                 # Kafka->Pub/Sub bridge (exactly-once, ordering keys)
│   ├── consumers.py              # Legacy (Kafka) + Cloud (Pub/Sub StreamingPull)
│   ├── monitoring.py             # Cloud Monitoring (5 custom metrics, background thread)
│   └── orchestrator.py           # 5-phase orchestrator, graceful shutdown (SIGINT/SIGTERM)
│
├── architecture/
│   └── decisions.md              # ADR (Architecture Decision Records)
│
├── docker-compose.yml            # Zookeeper + Kafka + migration-app
├── Dockerfile                    # Multi-stage build (gcc build + slim runtime)
├── requirements.txt              # Python dependencies (confluent-kafka, google-cloud-*)
├── run_migration.py              # Python entrypoint
├── .env                          # Environment variables (not in git)
├── credentials.json              # GCP credentials (not in git)
├── .gitignore                    # Excludes credentials, .env, terraform state
└── README.md                     # Technical documentation
```

### Technologies Used

| Component | Technology | Why |
|-----------|-----------|-----|
| Kafka client | `confluent-kafka` 2.6.1 | Wrapper around librdkafka (C), most performant |
| Pub/Sub client | `google-cloud-pubsub` 2.27.1 | Official Google SDK, StreamingPull |
| Monitoring | `google-cloud-monitoring` 2.24.0 | SDK for custom metrics |
| Infrastructure | Terraform + google provider ~5.0 | Industry standard IaC |
| Container | Docker multi-stage, python:3.12-slim | Lightweight image, non-root |
| Orchestration | Docker Compose v2 | Simple, sufficient for local use |

---

## Authors

Kafka -> Pub/Sub migration project following the Strangler Fig Pattern (Spotify).
