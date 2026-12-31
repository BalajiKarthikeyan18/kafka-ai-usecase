# Confluent Schema Validation & Registration Assistant

A Streamlit proof of concept that uses Google AI Studio (Gemini) to review Kafka schemas and Confluent Cloud APIs to inspect topics, recreate topics when required, register schemas, and fetch the registered schema.

## Supported schema types

- Avro (`.avsc`, or JSON content selected as Avro)
- JSON Schema (`.json`)
- Protobuf (`.proto`)

The schema type is selected in the UI. File extensions are not used as the sole source of truth.

## Workflow

1. Upload a schema and enter a Kafka topic.
2. Run deterministic local validation:
   - Avro: JSON parsing and `fastavro` schema parsing.
   - JSON Schema: JSON parsing and JSON Schema meta-schema validation.
   - Protobuf: compile using `grpcio-tools` / `protoc`.
3. Gemini reviews naming consistency, design, likely compatibility concerns, and other recommendations.
4. If Gemini reports blocking issues, the Confluent operation is stopped.
5. If approved, the app checks the default `TopicNameStrategy` subject: `<topic>-value`.
6. If both the topic and subject already exist, the app captures the topic's partition count, replication factor, and explicitly configured topic-level settings, then deletes and recreates the topic with those settings.
7. If the topic does not exist, the app creates it using the sidebar defaults.
8. The schema is registered under `<topic>-value`, then the latest registered schema is fetched and displayed.

If the subject exists but the Kafka topic does not, the app creates the topic using the selected defaults and registers the submitted schema. If the topic exists but the subject does not, the topic is left untouched and the schema is registered.

## Important data-loss warning

Deleting and recreating a Kafka topic permanently deletes its messages. The app requires an explicit acknowledgement before it starts the Confluent operation. Do not run the recreation flow against a production topic unless data loss is intended and approved.

Topic configuration preservation is best-effort: the app preserves non-default, writable, non-sensitive topic configuration values returned by Kafka `describe_configs`, along with partition count and replication factor. Broker defaults and inherited settings are not copied as explicit topic overrides.

The app does not preserve consumer-group offsets, ACLs, or external dependencies. Review these separately before recreating a topic. The app does not rely on an `is_internal` attribute from `TopicMetadata`, because that attribute is not exposed by the `confluent-kafka` Python AdminClient metadata object. Avoid entering broker-managed internal topic names. Topic deletion may also be disabled by cluster policy or insufficient permissions.

## Prerequisites

- Python 3.10+
- A Confluent Cloud Kafka cluster
- Kafka API key/secret with permission to describe, create, and delete topics
- Schema Registry API key/secret with permission to read subjects and register schemas
- Google AI Studio API key
- Network access from the machine running Streamlit to Kafka and Schema Registry

## Setup

### 1. Create and activate a virtual environment

Windows PowerShell:

```powershell
py -m venv .venv
.venv\Scripts\Activate.ps1
```

Linux / WSL / macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure credentials

Copy `.env.example` to `.env` and populate the values:

```bash
cp .env.example .env
```

On Windows, you can copy the file manually or run:

```powershell
Copy-Item .env.example .env
```

Required variables:

```dotenv
KAFKA_API_KEY=
KAFKA_API_SECRET=
KAFKA_BOOTSTRAP_SERVER=

SCHEMA_REGISTRY_API_KEY=
SCHEMA_REGISTRY_API_SECRET=
SCHEMA_REGISTRY_ENDPOINT=

GEMINI_API_KEY=
```

`CONFLUENT_CLOUD_API_KEY`, `CONFLUENT_CLOUD_API_SECRET`, `KAFKA_REST_ENDPOINT`, `KAFKA_CLUSTER_ID`, and `KAFKA_ENV_ID` are included in the template for the wider Confluent environment but are not needed by the current Kafka AdminClient + Schema Registry REST workflow.

### 4. Run Streamlit

```bash
streamlit run app.py
```

Open the local URL printed by Streamlit, normally `http://localhost:8501`.

## Permissions and credentials

Use least-privilege API keys. The Kafka API key must be associated with the target cluster and have sufficient ACL/RBAC permissions for topic metadata, topic configuration description, topic deletion, and topic creation. The Schema Registry key must be associated with the correct Schema Registry cluster and allow subject lookup/listing and schema registration.

Never commit `.env` to source control. The included `.gitignore` excludes it.

## Design notes and limitations

- Gemini is an advisory reviewer, not a formal schema compatibility engine. The Schema Registry's configured compatibility policy is enforced when the schema is registered.
- Gemini can make mistakes. Review findings before proceeding.
- The app uses `TopicNameStrategy` and registers only the value subject (`<topic>-value`). Key subjects and custom subject-name strategies are not implemented.
- The app registers the uploaded schema type as AVRO, JSON, or PROTOBUF.
- Protobuf compilation currently expects a self-contained `.proto` file. Imports that require separate uploaded dependency files are not resolved by this UI.
- The topic recreation path is destructive and does not restore topic data, consumer offsets, ACLs, or external integrations.
- If a topic is deleted and a later operation fails, inspect the cluster and recreate the topic manually if needed.
- `KAFKA_REST_ENDPOINT` and the Confluent Cloud management API credentials are not used in this implementation.

## Suggested production hardening

Before using this as a production tool, add:
- A dry-run plan and separate approval from an authorized operator.
- A backup/export process for topic data where appropriate.
- ACL and consumer-group-offset inventory/restore.
- A schema compatibility preflight endpoint before registration.
- Audit logging with user identity and operation IDs.
- A configurable subject naming strategy and key/value selection.
- A Protobuf multi-file upload workflow.
- Automated tests and environment-specific policy controls.
