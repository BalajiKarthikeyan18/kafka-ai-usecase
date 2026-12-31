import json
import os
import re
import tempfile
import time
from pathlib import Path
from urllib.parse import quote

import requests
import streamlit as st
from dotenv import load_dotenv
from google import genai
from google.genai import types
from jsonschema import Draft202012Validator
from fastavro import parse_schema
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

load_dotenv()

st.set_page_config(page_title="Confluent Schema Assistant", page_icon="🧩", layout="wide")

SCHEMA_TYPES = {"Avro": "AVRO", "JSON Schema": "JSON", "Protobuf": "PROTOBUF"}
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")


def required_env():
    required = [
        "KAFKA_API_KEY", "KAFKA_API_SECRET", "KAFKA_BOOTSTRAP_SERVER",
        "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET",
        "SCHEMA_REGISTRY_ENDPOINT", "GEMINI_API_KEY",
    ]
    missing = [key for key in required if not os.getenv(key)]
    return missing


def normalize_endpoint(value):
    return value.rstrip("/")


def schema_registry_session():
    endpoint = normalize_endpoint(os.environ["SCHEMA_REGISTRY_ENDPOINT"])
    session = requests.Session()
    session.auth = (
        os.environ["SCHEMA_REGISTRY_API_KEY"],
        os.environ["SCHEMA_REGISTRY_API_SECRET"],
    )
    session.headers.update({"Accept": "application/vnd.schemaregistry.v1+json, application/json"})
    return endpoint, session


def sr_request(method, path, **kwargs):
    endpoint, session = schema_registry_session()
    response = session.request(method, f"{endpoint}{path}", timeout=30, **kwargs)
    if response.status_code >= 400:
        try:
            detail = response.json()
        except ValueError:
            detail = response.text
        raise RuntimeError(f"Schema Registry returned HTTP {response.status_code}: {detail}")
    if response.status_code == 204 or not response.content:
        return None
    return response.json()


def validate_locally(schema_text, schema_type):
    """Perform deterministic syntax/structural validation before asking Gemini."""
    if not schema_text.strip():
        raise ValueError("The uploaded schema file is empty.")

    if schema_type == "AVRO":
        try:
            parsed = json.loads(schema_text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Avro must be valid JSON. {exc}") from exc
        try:
            parse_schema(parsed)
        except Exception as exc:
            raise ValueError(f"Avro schema validation failed: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("An Avro schema must be a JSON object or named type.")
        return parsed

    if schema_type == "JSON":
        try:
            parsed = json.loads(schema_text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"JSON Schema must be valid JSON. {exc}") from exc
        try:
            Draft202012Validator.check_schema(parsed)
        except Exception as exc:
            raise ValueError(f"JSON Schema meta-validation failed: {exc}") from exc
        return parsed

    # Protobuf: compile with protoc so syntax errors are caught locally.
    try:
        from grpc_tools import protoc
    except ImportError as exc:
        raise ValueError("Protobuf validation requires grpcio-tools. Install requirements.txt.") from exc
    with tempfile.TemporaryDirectory() as temp_dir:
        proto_path = Path(temp_dir) / "uploaded.proto"
        descriptor_path = Path(temp_dir) / "schema.pb"
        proto_path.write_text(schema_text, encoding="utf-8")
        result = protoc.main([
            "grpc_tools.protoc",
            f"-I{temp_dir}",
            f"--descriptor_set_out={descriptor_path}",
            "--include_imports",
            str(proto_path),
        ])
        if result != 0:
            raise ValueError(
                "Protobuf compilation failed. Check syntax and ensure imported .proto files "
                "are available. This upload workflow currently accepts a single self-contained file."
            )
    return {"compiled": True}


def gemini_review(schema_text, schema_type, topic_name, schema_file_name):
    client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])
    response_schema = {
        "type": "OBJECT",
        "properties": {
            "approved": {"type": "BOOLEAN"},
            "summary": {"type": "STRING"},
            "issues": {
                "type": "ARRAY",
                "items": {
                    "type": "OBJECT",
                    "properties": {
                        "severity": {"type": "STRING", "enum": ["error", "warning", "info"]},
                        "category": {"type": "STRING"},
                        "finding": {"type": "STRING"},
                        "suggestion": {"type": "STRING"}
                    },
                    "required": ["severity", "category", "finding", "suggestion"]
                }
            },
            "naming_assessment": {"type": "STRING"},
            "design_assessment": {"type": "STRING"},
            "assumptions": {"type": "ARRAY", "items": {"type": "STRING"}}
        },
        "required": [
            "approved", "summary", "issues", "naming_assessment",
            "design_assessment", "assumptions"
        ]
    }
    prompt = f"""
You are a senior Apache Kafka and Confluent Schema Registry schema reviewer.
Review the supplied {schema_type} schema for the topic named "{topic_name}".
Uploaded filename: {schema_file_name}

Review:
1. Schema-format and structural correctness (local deterministic validation has already run).
2. Naming consistency: topic name versus Avro record name/namespace, JSON Schema title/$id/definitions,
   or Protobuf package/message names. Do not assume the topic and record must have identical names;
   flag only confusing or inconsistent conventions and explain the convention used.
3. Field/message/property naming consistency and common Kafka event-schema conventions.
4. Potential design issues: nullable/optional fields, defaults, enum evolution, logical types,
   ambiguous names, overly generic fields, sensitive data hints, and likely compatibility risks.
5. Any references/imports that appear missing or suspicious.

Be practical. Do not invent organizational standards. Distinguish definite errors from recommendations.
Do not reject a schema merely because a valid naming style differs from your preference.
Set approved=false if there is a definite error or a material naming mismatch that should be fixed
before registration. Warnings and informational recommendations alone should not block approval.
Return only the requested JSON structure.

SCHEMA:
{schema_text}
"""
    result = client.models.generate_content(
        model=GEMINI_MODEL,
        contents=prompt,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=response_schema,
            temperature=0.1,
        ),
    )
    return json.loads(result.text)


def kafka_admin():
    config = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVER"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "client.id": "streamlit-schema-assistant",
    }
    return AdminClient(config)


def inspect_topic(admin, topic_name):
    metadata = admin.list_topics(topic=topic_name, timeout=15)
    topic_meta = metadata.topics.get(topic_name)
    if topic_meta is None or topic_meta.error is not None:
        return None
    partitions = topic_meta.partitions
    if not partitions:
        raise RuntimeError(f"Topic {topic_name} exists but partition metadata is unavailable.")
    first_partition = next(iter(partitions.values()))
    replication_factor = len(first_partition.replicas)
    resource = ConfigResource(ResourceType.TOPIC, topic_name)
    configs_future = admin.describe_configs([resource])[resource]
    config_entries = configs_future.result()
    preserved_configs = {}
    for key, entry in config_entries.items():
        if (
            not entry.is_default
            and not entry.is_read_only
            and not entry.is_sensitive
            and entry.value is not None
        ):
            preserved_configs[key] = entry.value
    return {
        "partitions": len(partitions),
        "replication_factor": replication_factor,
        "configs": preserved_configs,
    }


def wait_for_topic(admin, topic_name, should_exist, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            metadata = admin.list_topics(topic=topic_name, timeout=10)
            topic_meta = metadata.topics.get(topic_name)
            exists = topic_meta is not None and topic_meta.error is None
            if exists == should_exist:
                return
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError(f"Timed out waiting for topic '{topic_name}' {'to appear' if should_exist else 'to be deleted'}.")


def create_topic(admin, topic_name, partitions, replication_factor, configs):
    new_topic = NewTopic(
        topic=topic_name,
        num_partitions=partitions,
        replication_factor=replication_factor,
        config=configs or None,
    )
    future = admin.create_topics([new_topic], operation_timeout=60)[topic_name]
    future.result()
    wait_for_topic(admin, topic_name, True)


def register_schema(subject, schema_text, schema_type):
    payload = {"schema": schema_text, "schemaType": schema_type}
    return sr_request(
        "POST",
        f"/subjects/{quote(subject, safe='')}/versions",
        json=payload,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )


def fetch_latest_schema(subject):
    return sr_request("GET", f"/subjects/{quote(subject, safe='')}/versions/latest")


def check_subject(subject):
    try:
        versions = sr_request("GET", f"/subjects/{quote(subject, safe='')}/versions")
        return versions
    except RuntimeError as exc:
        # A 404 means the subject has no active versions. Do not swallow auth/server errors.
        if "HTTP 404" in str(exc):
            return []
        raise


def delete_subject_soft_and_hard(subject):
    """
    Delete every version associated with a subject:
      1. Soft-delete the subject.
      2. Permanently (hard) delete the soft-deleted subject.
    Calling both operations even when the subject is not active also cleans up
    a subject that may have been soft-deleted during an earlier failed run.
    """
    endpoint, session = schema_registry_session()
    encoded_subject = quote(subject, safe='')

    soft_response = session.delete(
        f"{endpoint}/subjects/{encoded_subject}",
        timeout=30,
    )
    if soft_response.status_code not in (200, 404):
        raise RuntimeError(
            f"Schema Registry soft deletion failed (HTTP {soft_response.status_code}): "
            f"{soft_response.text}"
        )

    hard_response = session.delete(
        f"{endpoint}/subjects/{encoded_subject}",
        params={"permanent": "true"},
        timeout=30,
    )
    if hard_response.status_code not in (200, 404):
        raise RuntimeError(
            f"Schema Registry hard deletion failed (HTTP {hard_response.status_code}): "
            f"{hard_response.text}"
        )

    remaining_versions = check_subject(subject)
    if remaining_versions:
        raise RuntimeError(
            f"Subject cleanup verification failed: {len(remaining_versions)} active version(s) remain."
        )

    return {
        "soft_delete_http_status": soft_response.status_code,
        "hard_delete_http_status": hard_response.status_code,
        "remaining_active_versions": 0,
    }


def render_review(review):
    st.subheader("Gemini review")
    if review["approved"]:
        st.success("Gemini approved the schema for registration.")
    else:
        st.error("Gemini found blocking issues. Registration is disabled until the schema is corrected.")
    st.write(review["summary"])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Naming assessment**")
        st.write(review["naming_assessment"])
    with c2:
        st.markdown("**Design assessment**")
        st.write(review["design_assessment"])
    if review.get("issues"):
        st.markdown("**Findings and suggestions**")
        for issue in review["issues"]:
            severity = issue["severity"].lower()
            with st.expander(f"{severity.upper()} · {issue['category']} · {issue['finding']}", expanded=(severity == "error")):
                st.write(issue["finding"])
                st.markdown(f"**Suggestion:** {issue['suggestion']}")
    if review.get("assumptions"):
        with st.expander("Review assumptions"):
            for item in review["assumptions"]:
                st.write(f"- {item}")


st.title("Confluent Schema Validation & Registration")
st.caption("Gemini-assisted review · Kafka topic management · Schema Registry")

missing = required_env()
if missing:
    st.error("Missing required .env values: " + ", ".join(missing))
    st.info("Copy .env.example to .env, fill in the credentials, and restart Streamlit.")
    st.stop()

with st.sidebar:
    st.header("Connection")
    st.success("Required credentials detected")
    st.caption("Credentials are read from the local .env file and are not shown here.")
    st.divider()
    st.markdown("**Default topic settings**")
    default_partitions = st.number_input("Partitions for a new topic", min_value=1, max_value=100, value=3)
    default_rf = st.number_input("Replication factor for a new topic", min_value=1, max_value=5, value=3)
    st.caption("These defaults are used only when the topic does not already exist.")

left, right = st.columns([1, 1])
with left:
    uploaded = st.file_uploader("Upload schema file", type=["avsc", "json", "proto", "txt"])
    schema_type_label = st.selectbox("Schema type", list(SCHEMA_TYPES.keys()))
with right:
    topic_name = st.text_input("Kafka topic name", placeholder="orders")
    subject_strategy = st.selectbox("Subject naming strategy", ["TopicNameStrategy (topic-value)"])
    st.text_input("Schema Registry subject", value=f"{topic_name}-value" if topic_name else "", disabled=True)

if uploaded:
    raw_bytes = uploaded.getvalue()
    try:
        schema_text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        st.error("The uploaded file must be UTF-8 encoded.")
        schema_text = ""
    with st.expander("Uploaded schema preview", expanded=False):
        st.code(schema_text, language="json" if schema_type_label != "Protobuf" else "protobuf")

    if st.button("1. Validate schema with Gemini", type="primary", disabled=not topic_name.strip() or not schema_text.strip()):
        if not re.fullmatch(r"[a-zA-Z0-9._-]+", topic_name.strip()):
            st.error("Topic name contains unsupported characters. Use letters, numbers, dots, underscores, or hyphens.")
            st.stop()
        with st.spinner("Running local schema checks and Gemini review..."):
            try:
                validate_locally(schema_text, SCHEMA_TYPES[schema_type_label])
                review = gemini_review(schema_text, SCHEMA_TYPES[schema_type_label], topic_name.strip(), uploaded.name)
                st.session_state["schema_review"] = review
                st.session_state["validated_schema_text"] = schema_text
                st.session_state["validated_schema_type"] = SCHEMA_TYPES[schema_type_label]
                st.session_state["validated_topic"] = topic_name.strip()
                st.session_state["validated_filename"] = uploaded.name
            except Exception as exc:
                st.session_state.pop("schema_review", None)
                st.error(f"Validation failed: {exc}")

if "schema_review" in st.session_state:
    review = st.session_state["schema_review"]
    render_review(review)

    review_matches_current_input = (
        st.session_state.get("validated_topic") == topic_name.strip()
        and st.session_state.get("validated_schema_text") == schema_text
        and st.session_state.get("validated_schema_type") == SCHEMA_TYPES[schema_type_label]
        and st.session_state.get("validated_filename") == uploaded.name
    )
    if review["approved"] and review_matches_current_input:
        st.divider()
        st.subheader("2. Review Confluent changes")
        subject = f"{topic_name.strip()}-value"
        st.write(f"Target subject: `{subject}`")
        st.warning(
            "If this subject already has one or more registered versions and the topic exists, "
            "the workflow will delete and recreate the topic before registering the uploaded schema. "
            "Deleting a Kafka topic permanently removes its messages."
        )
        acknowledge = st.checkbox("I understand that recreating an existing topic permanently deletes its data.")
        run_registration = st.button(
            "3. Check Confluent and register schema",
            type="primary",
            disabled=not acknowledge,
        )
        if run_registration:
            admin = None
            try:
                with st.spinner("Inspecting Kafka topic and Schema Registry subject..."):
                    admin = kafka_admin()
                    existing_topic = inspect_topic(admin, topic_name.strip())
                    existing_versions = check_subject(subject)
                    subject_exists = len(existing_versions) > 0

                    if existing_topic and subject_exists:
                        st.warning(
                            f"Found {len(existing_versions)} registered subject version(s). "
                            f"Recreating topic with {existing_topic['partitions']} partitions, "
                            f"replication factor {existing_topic['replication_factor']}, and "
                            f"{len(existing_topic['configs'])} explicit topic configuration(s)."
                        )
                        delete_future = admin.delete_topics([topic_name.strip()], operation_timeout=60)[topic_name.strip()]
                        delete_future.result()
                        wait_for_topic(admin, topic_name.strip(), False)
                        create_topic(
                            admin,
                            topic_name.strip(),
                            existing_topic["partitions"],
                            existing_topic["replication_factor"],
                            existing_topic["configs"],
                        )
                    elif existing_topic is None:
                        create_topic(
                            admin,
                            topic_name.strip(),
                            int(default_partitions),
                            int(default_rf),
                            {},
                        )

                with st.spinner("Soft-deleting and hard-deleting the existing Schema Registry subject..."):
                    deletion_result = delete_subject_soft_and_hard(subject)

                with st.spinner("Registering the uploaded schema as a fresh subject..."):
                    registration = register_schema(
                        subject,
                        st.session_state["validated_schema_text"],
                        st.session_state["validated_schema_type"],
                    )
                    latest = fetch_latest_schema(subject)

                if latest.get("version") != 1:
                    raise RuntimeError(
                        f"Schema was registered, but Schema Registry returned version "
                        f"{latest.get('version')} instead of Version 1. Check for remaining "
                        f"soft-deleted subject state or concurrent registrations."
                    )

                st.success("Schema replacement completed. The subject now has exactly one active version (Version 1).")
                st.caption(
                    "Existing subject versions were soft-deleted and permanently deleted before "
                    "the new schema was registered."
                )
                metric_cols = st.columns(4)
                metric_cols[0].metric("Schema ID", registration.get("id", latest.get("id", "—")))
                metric_cols[1].metric("Subject", latest.get("subject", subject))
                metric_cols[2].metric("Version", latest.get("version", "—"))
                metric_cols[3].metric("Schema type", latest.get("schemaType", st.session_state["validated_schema_type"]))
                st.markdown("**Schema fetched from Schema Registry**")
                st.code(latest.get("schema", ""), language="json" if latest.get("schemaType") != "PROTOBUF" else "protobuf")
                st.json({
                    "subject": latest.get("subject", subject),
                    "version": latest.get("version"),
                    "id": latest.get("id"),
                    "schemaType": latest.get("schemaType"),
                    "active_versions_after_registration": check_subject(subject),
                    "subject_deletion": deletion_result,
                    "registration_response": registration,
                })
            except Exception as exc:
                st.error(f"Confluent operation failed: {exc}")
                st.warning(
                    "If topic deletion succeeded but recreation or registration failed, "
                    "the topic may need to be recreated manually. Check Kafka and Schema Registry state."
                )
            finally:
                admin = None
    elif not review_matches_current_input:
        st.info("The uploaded schema, schema type, or topic has changed since validation. Run validation again before registering.")
    elif not review["approved"]:
        st.info("Correct the blocking findings in your schema file, upload the revised file, and run validation again.")
else:
    st.info("Upload a schema file and enter a topic name to begin.")
