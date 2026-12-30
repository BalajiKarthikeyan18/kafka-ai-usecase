"""Confluent Cloud FinOps chatbot: complete inventory + schema-aware MCP planner.

Ownership model:
- Environment and Kafka cluster: Platform-owned; naming conventions classify scope.
- Topics/connectors and other application resources: group by resource tags.
- Topics/connectors retain exact parent cluster/environment IDs.
- A cluster-cost view includes the cluster and all child topics, but never splits
  the cluster's billed amount across topics or fabricates topic-level charges.

Run: streamlit run chatbot_backend.py
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import streamlit as st
from dotenv import load_dotenv
from google import genai
from google.genai import types

try:
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
except ImportError:  # pragma: no cover
    ClientSession = StdioServerParameters = stdio_client = None

APP_DIR = Path(__file__).resolve().parent
PARENT_DIR = APP_DIR.parent
PARENT_ENV = PARENT_DIR / ".env"
APP_ENV = APP_DIR / ".env"
CONFIG_PATH = Path(os.getenv("CONFLUENT_MCP_CONFIG", str(PARENT_DIR / "config.yaml"))).expanduser()
if not CONFIG_PATH.is_absolute():
    CONFIG_PATH = (PARENT_DIR / CONFIG_PATH).resolve()
load_dotenv(PARENT_ENV, override=False)
load_dotenv(APP_ENV, override=False)

DATA_DIR = APP_DIR / "data_store"
HISTORY_DIR = DATA_DIR / "chat_history"
HISTORY_DIR.mkdir(parents=True, exist_ok=True)
GOOGLE_API_KEY = (os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip()
CONFLUENT_API_KEY = os.getenv("CONFLUENT_CLOUD_API_KEY", "").strip()
CONFLUENT_API_SECRET = os.getenv("CONFLUENT_CLOUD_API_SECRET", "").strip()
BILLING_API_URL = os.getenv("CONFLUENT_BILLING_URL", "https://api.confluent.cloud/billing/v1/costs").strip()
MCP_PACKAGE = os.getenv("CONFLUENT_MCP_PACKAGE", "@confluentinc/mcp-confluent")
MCP_TIMEOUT = int(os.getenv("MCP_TIMEOUT_SECONDS", "180"))
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT_SECONDS", "45"))
MAX_DAYS_PER_REQUEST = 31
MAX_CONTEXT_ROWS = 500
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("confluent-finops-chatbot")

class FinOpsError(RuntimeError):
    pass


def money(value: float) -> str:
    return f"${value:,.4f}"


def as_float(value: Any) -> float:
    try:
        return float(value) if value not in (None, "") else 0.0
    except (TypeError, ValueError):
        return 0.0


def parse_environment_name(name: str | None) -> dict[str, str | None]:
    # {organization}-{team}-{environment}; organization has no independent convention.
    m = re.fullmatch(r"(?P<organization>[^-]+)-(?P<team>[^-]+)-(?P<environment>[^-]+)", (name or "").strip())
    return m.groupdict() if m else {"organization": None, "team": None, "environment": None}


def parse_cluster_name(name: str | None) -> dict[str, str | None]:
    # {team}-src-{environment}-clst
    m = re.fullmatch(r"(?P<team>[^-]+)-src-(?P<environment>[^-]+)-clst", (name or "").strip(), re.I)
    return m.groupdict() if m else {"team": None, "environment": None}


def _decode_result(result: Any) -> Any:
    structured = getattr(result, "structuredContent", None) or getattr(result, "structured_content", None)
    if structured is not None:
        return structured
    chunks = []
    for block in getattr(result, "content", []) or []:
        raw = getattr(block, "text", None)
        if raw:
            try:
                chunks.append(json.loads(raw))
            except json.JSONDecodeError:
                chunks.append(raw)
    if len(chunks) == 1:
        return chunks[0]
    return chunks


def _walk(value: Any):
    if isinstance(value, dict):
        yield value
        for v in value.values():
            if isinstance(v, (dict, list)):
                yield from _walk(v)
    elif isinstance(value, list):
        for v in value:
            yield from _walk(v)


def _tool_schema(tool: Any) -> dict[str, Any]:
    schema = getattr(tool, "inputSchema", None) or getattr(tool, "input_schema", None) or {}
    return schema if isinstance(schema, dict) else {}


def _arguments_for(schema: dict[str, Any], env_id: str | None = None, cluster_id: str | None = None) -> dict[str, Any]:
    """Populate only schema-declared fields; handles MCP camelCase and snake_case."""
    props = schema.get("properties", {})
    args: dict[str, Any] = {}
    env_names = {"environment_id", "environmentId", "env_id", "envId"}
    cluster_names = {"cluster_id", "clusterId", "kafka_cluster_id", "kafkaClusterId"}
    for key in props:
        if key in env_names and env_id:
            args[key] = env_id
        elif key in cluster_names and cluster_id:
            args[key] = cluster_id
        elif key in {"page_size", "pageSize", "limit"}:
            args[key] = 500
        elif key in {"offset"}:
            args[key] = 0
    return args


async def _mcp_inventory_async() -> dict[str, Any]:
    if not all((ClientSession, StdioServerParameters, stdio_client)):
        raise FinOpsError("MCP Python SDK is missing. Install the requirements.txt dependencies.")
    if not CONFIG_PATH.is_file():
        raise FinOpsError(f"MCP config.yaml was not found: {CONFIG_PATH}")
    if os.name == "nt":
        command = os.getenv("COMSPEC", "cmd.exe")
        args = ["/d", "/s", "/c", "npx.cmd", "-y", MCP_PACKAGE, "--config", str(CONFIG_PATH)]
    else:
        command = os.getenv("CONFLUENT_MCP_COMMAND", "npx")
        args = ["-y", MCP_PACKAGE, "--config", str(CONFIG_PATH)]
    params = StdioServerParameters(command=command, args=args, env=os.environ.copy(), cwd=str(PARENT_DIR))
    async with stdio_client(params, errlog=None) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            listed = await session.list_tools()
            tool_map = {t.name: t for t in listed.tools}
            catalogue = [{"name": t.name, "description": t.description or "", "inputSchema": _tool_schema(t)} for t in listed.tools]
            results: list[dict[str, Any]] = []
            errors: list[dict[str, str]] = []

            async def call(name: str, env_id: str | None = None, cluster_id: str | None = None, purpose: str = "organization inventory"):
                tool = tool_map.get(name)
                if not tool:
                    return None
                args2 = _arguments_for(_tool_schema(tool), env_id, cluster_id)
                try:
                    result = await session.call_tool(name, arguments=args2)
                    decoded = _decode_result(result)
                    entry = {"tool": name, "purpose": purpose, "arguments": args2, "result": decoded,
                             "is_error": bool(getattr(result, "isError", False))}
                    results.append(entry)
                    if entry["is_error"]:
                        errors.append({"tool": name, "error": str(decoded)[:1200]})
                    return decoded
                except Exception as exc:
                    errors.append({"tool": name, "error": f"{type(exc).__name__}: {exc}"})
                    return None

            # Full organization traversal: organization -> environments -> clusters -> child resources.
            await call("list-organizations", purpose="discover organizations")
            env_result = await call("list-environments", purpose="discover every environment")
            envs = _extract_environment_records(env_result)
            # Some MCP responses return text; extraction is performed below too.
            for env in envs:
                eid = env.get("id")
                if eid:
                    await call("read-environment", eid, purpose="read environment details")
            clusters_by_env: dict[str, list[dict[str, Any]]] = {}
            for env in envs:
                eid = env.get("id")
                cluster_result = await call("list-clusters", eid, purpose=f"discover clusters in {eid}") if eid else None
                clusters_by_env[eid or ""] = _extract_cluster_records(cluster_result, eid)
            # Also call list-clusters without scope when the tool supports it, to catch global results.
            if not envs:
                await call("list-clusters", purpose="discover clusters")
            for eid, clusters in clusters_by_env.items():
                for cluster in clusters:
                    cid = cluster.get("id")
                    if not cid:
                        continue
                    await call("list-topics", eid, cid, purpose=f"list topics in cluster {cid}")
                    await call("list-connectors", eid, cid, purpose=f"list connectors in cluster {cid}")
                    await call("list-consumer-groups", eid, cid, purpose=f"list consumer groups in cluster {cid}")
            for env in envs:
                eid = env.get("id")
                if not eid:
                    continue
                await call("list-compute-pools", eid, purpose=f"list Flink compute pools in {eid}")
                await call("list-schemas", eid, purpose=f"list schemas in {eid}")
                tag_result = await call("list-tags", eid, purpose=f"list tag definitions in {eid}")
                # Discover topic-to-tag assignments using the live tag definitions.
                # The MCP tool schema is inspected before supplying topicTag/environment_id.
                tag_names = _extract_tag_names(tag_result)
                search_tool = tool_map.get("search-topics-by-tag")
                if search_tool:
                    props = _tool_schema(search_tool).get("properties", {})
                    tag_key = next((k for k in ("topicTag", "topic_tag", "tag") if k in props), None)
                    env_key = next((k for k in ("environment_id", "environmentId") if k in props), None)
                    if tag_key:
                        for tag_name in tag_names:
                            args = {tag_key: tag_name}
                            if env_key: args[env_key] = eid
                            await call("search-topics-by-tag", args, f"find topics assigned tag {tag_name} in {eid}")
            # Additional schema-aware inventory tools that are organization-wide and read-only.
            for name in ("list-configured-connections", "list-available-metrics"):
                await call(name, purpose="discover additional organization metadata")

            # Retain tool schemas and results. The agent planner can use these schemas for follow-up queries.
            return {"tool_count": len(catalogue), "catalog": catalogue, "results": results, "errors": errors,
                    "environment_records": envs, "cluster_records": [c for group in clusters_by_env.values() for c in group]}


def _extract_environment_records(value: Any) -> list[dict[str, Any]]:
    out, seen = [], set()
    for obj in _walk(value):
        name = obj.get("name") or obj.get("display_name") or obj.get("environment_name")
        rid = obj.get("id") or obj.get("environment_id") or obj.get("environmentId")
        if name and rid and str(rid).startswith("env-") and str(rid) not in seen:
            seen.add(str(rid)); out.append({"id": str(rid), "name": str(name), "raw": obj})
    text = _all_text(value)
    for name, rid in re.findall(r"Environment:\s*([^\r\n]+)\s*\r?\n\s*ID:\s*(env-[\w-]+)", text, re.I):
        if rid not in seen:
            seen.add(rid); out.append({"id": rid, "name": name.strip(), "raw": {"id": rid, "name": name.strip()}})
    return out


def _extract_cluster_records(value: Any, env_id: str | None) -> list[dict[str, Any]]:
    out, seen = [], set()
    for obj in _walk(value):
        name = obj.get("name") or obj.get("display_name") or obj.get("cluster_name")
        rid = obj.get("id") or obj.get("cluster_id") or obj.get("clusterId")
        if name and rid and str(rid).startswith("lkc-") and str(rid) not in seen:
            seen.add(str(rid)); out.append({"id": str(rid), "name": str(name), "environment_id": obj.get("environment_id") or obj.get("environmentId") or env_id, "raw": obj})
    text = _all_text(value)
    blocks = re.split(r"(?=^Cluster:\s*)", text, flags=re.I | re.M)
    for block in blocks:
        nm = re.search(r"^Cluster:\s*(.+)$", block, re.I | re.M)
        im = re.search(r"^\s*ID:\s*(lkc-[\w-]+)", block, re.I | re.M)
        em = re.search(r"^\s*Environment ID:\s*(env-[\w-]+)", block, re.I | re.M)
        if nm and im and im.group(1) not in seen:
            seen.add(im.group(1)); out.append({"id": im.group(1), "name": nm.group(1).strip(), "environment_id": em.group(1) if em else env_id, "raw_text": block})
    return out


def _all_text(value: Any) -> str:
    if isinstance(value, str): return value
    if isinstance(value, list): return "\n".join(_all_text(v) for v in value)
    if isinstance(value, dict): return "\n".join(_all_text(v) for v in value.values())
    return str(value or "")


def _json_values_from_text(text: str) -> list[Any]:
    """Decode JSON arrays/objects embedded in MCP human-readable text."""
    values: list[Any] = []
    decoder = json.JSONDecoder()
    for i, char in enumerate(text):
        if char not in "[{":
            continue
        try:
            value, _ = decoder.raw_decode(text[i:])
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(value, (dict, list)):
            values.append(value)
    return values


def _extract_tag_names(value: Any) -> list[str]:
    names, seen = [], set()
    candidates = [value]
    text = _all_text(value)
    candidates.extend(_json_values_from_text(text))
    for candidate in candidates:
        for obj in _walk(candidate):
            tag_name = obj.get("tagName") or obj.get("tag_name") or obj.get("name")
            if isinstance(tag_name, str) and tag_name.strip() and tag_name.strip() not in seen:
                seen.add(tag_name.strip())
                names.append(tag_name.strip())
    for candidate in re.findall(r"(?:Tag|tagName|tag_name)\s*[:=]\s*([^,\r\n]+)", text):
        candidate = candidate.strip().strip('"\' ')
        if candidate and candidate not in seen:
            seen.add(candidate)
            names.append(candidate)
    return names


def _resource_rows(agent: dict[str, Any]) -> list[dict[str, Any]]:
    rows, seen = [], set()
    # The organization traversal already parsed text-formatted environment and
    # cluster records. Preserve those canonical records rather than trying to
    # rediscover them from MCP text in each result envelope.
    for env in agent.get("environments", []):
        rid, name = env.get("id"), env.get("name")
        if rid and name:
            rows.append({"resource_type": "environment", "resource_id": rid, "name": name,
                         "environment_id": rid, "cluster_id": None, "tags": [],
                         "raw": env.get("raw", env), "source_tool": "list-environments"})
            seen.add(("environment", str(rid), "", ""))
    for cluster in agent.get("clusters", []):
        rid, name = cluster.get("id"), cluster.get("name")
        if rid and name:
            rows.append({"resource_type": "kafka_cluster", "resource_id": rid, "name": name,
                         "environment_id": cluster.get("environment_id"), "cluster_id": rid,
                         "tags": [], "raw": cluster.get("raw", cluster),
                         "source_tool": "list-clusters"})
            seen.add(("kafka_cluster", str(rid), "", str(cluster.get("environment_id") or "")))
    for call in agent.get("results", []):
        tool, value, args = call.get("tool", "unknown"), call.get("result"), call.get("arguments", {})
        env_arg = args.get("environment_id") or args.get("environmentId")
        cluster_arg = args.get("cluster_id") or args.get("clusterId")
        objects = list(_walk(value))
        for obj in objects:
            rid = obj.get("id") or obj.get("resource_id") or obj.get("cluster_id") or obj.get("clusterId") or obj.get("topic_id") or obj.get("connector_id") or obj.get("compute_pool_id")
            name = obj.get("name") or obj.get("display_name") or obj.get("resource_name") or obj.get("topic_name") or obj.get("connector_name") or obj.get("subject")
            if name is None and tool in {"list-topics", "list-connectors"}:
                continue
            if rid is None and name is None:
                continue
            key = (tool, str(rid or name), str(cluster_arg or ""), str(env_arg or ""))
            if key in seen: continue
            seen.add(key)
            tags = _extract_tags(obj)
            rtype = {"list-environments":"environment", "read-environment":"environment", "list-clusters":"kafka_cluster", "list-topics":"topic", "list-connectors":"connector", "list-compute-pools":"flink_compute_pool", "list-schemas":"schema", "list-consumer-groups":"consumer_group"}.get(tool, tool.removeprefix("list-").rstrip("s"))
            row = {"resource_type": rtype, "resource_id": str(rid) if rid else None, "name": str(name) if name else None,
                   "environment_id": obj.get("environment_id") or obj.get("environmentId") or env_arg,
                   "cluster_id": obj.get("cluster_id") or obj.get("clusterId") or cluster_arg,
                   "tags": tags, "raw": obj, "source_tool": tool}
            # Parse text-formatted records for environment and cluster calls.
            if tool in {"list-environments", "read-environment"} and not row["name"]:
                continue
            rows.append(row)
        if tool == "list-topics":
            for name in re.findall(r"(?:Kafka topics|Topics):\s*([^\r\n]+)", _all_text(value), re.I):
                for topic in re.split(r"[,;]\s*", name):
                    topic = topic.strip()
                    if topic and topic.lower() not in {"none", "(none)"}:
                        key=(tool,topic,str(cluster_arg or ""))
                        if key not in seen:
                            seen.add(key); rows.append({"resource_type":"topic","resource_id":None,"name":topic,"environment_id":env_arg,"cluster_id":cluster_arg,"tags":[],"raw":{"name":topic},"source_tool":tool})
        if tool == "search-topics-by-tag":
            tag_value = args.get("topicTag") or args.get("topic_tag") or args.get("tag")
            txt = _all_text(value)
            tagged_records = []
            for obj in objects:
                qname = obj.get("qualifiedName") or obj.get("qualified_name") or obj.get("entityName") or obj.get("entity_name")
                topic_name = obj.get("topicName") or obj.get("topic_name") or obj.get("name") or obj.get("entityName")
                if qname or topic_name:
                    tagged_records.append((str(topic_name or qname), str(qname or "")))
            for line in txt.splitlines():
                # Parse comma-separated text responses, but do not interpret
                # status/header lines as topic names.
                if re.search(r"(?:Topics|Kafka topics)\s*:", line, re.I):
                    line = re.sub(r"^.*?(?:Topics|Kafka topics)\s*:\s*", "", line, flags=re.I)
                    tagged_records.extend((x.strip(), "") for x in re.split(r"[,;]\s*", line) if x.strip())
            for topic, qname in tagged_records:
                if topic.lower() in {"none", "(none)"}: continue
                qparts = qname.split(":")
                qualified_cluster = next((part for part in qparts if part.startswith("lkc-")), None)
                parent_cluster_id = cluster_arg or qualified_cluster
                # Keep tag evidence and parent ID when the qualified name supplies it.
                key=("tagged-topic",topic,str(parent_cluster_id or ""),str(tag_value or ""))
                if key not in seen:
                    seen.add(key)
                    rows.append({"resource_type":"topic","resource_id":None,"name":topic,
                                 "environment_id":env_arg,"cluster_id":parent_cluster_id,
                                 "tags":[str(tag_value)] if tag_value else [],
                                 "raw":{"name":topic,"qualified_name":qname,"tag":tag_value},
                                 "source_tool":tool})
        if tool == "list-connectors":
            txt = re.sub(r"^Active Connectors:\s*", "", _all_text(value).strip(), flags=re.I)
            for name in re.split(r"[,;]\s*", txt):
                name=name.strip()
                if name and name.lower() not in {"none", "(none)"}:
                    key=(tool,name,str(cluster_arg or ""))
                    if key not in seen:
                        seen.add(key); rows.append({"resource_type":"connector","resource_id":None,"name":name,"environment_id":env_arg,"cluster_id":cluster_arg,"tags":[],"raw":{"name":name},"source_tool":tool})
    # Merge tag-search evidence into the scoped list-topics record for the same
    # topic and cluster. Preserve distinct rows if the same topic name exists in
    # different clusters.
    tagged = [r for r in rows if r.get("source_tool") == "search-topics-by-tag"]
    for tag_row in tagged:
        for row in rows:
            if row is tag_row or row.get("resource_type") != "topic":
                continue
            same_name = row.get("name") == tag_row.get("name")
            same_cluster = row.get("cluster_id") == tag_row.get("cluster_id")
            same_environment = row.get("environment_id") == tag_row.get("environment_id")
            # If the tag-search response omits qualifiedName/cluster ID, merge
            # only when the topic name resolves uniquely inside that environment.
            candidates = [candidate for candidate in rows
                          if candidate.get("resource_type") == "topic"
                          and candidate.get("name") == tag_row.get("name")
                          and candidate.get("environment_id") == tag_row.get("environment_id")
                          and candidate.get("cluster_id")]
            unique_parent = len({candidate.get("cluster_id") for candidate in candidates}) == 1
            if same_name and ((tag_row.get("cluster_id") and same_cluster) or
                              (not tag_row.get("cluster_id") and same_environment and unique_parent)):
                if not tag_row.get("cluster_id") and unique_parent:
                    tag_row["cluster_id"] = candidates[0].get("cluster_id")
                row["tags"] = sorted(set(row.get("tags", [])) | set(tag_row.get("tags", [])))
                row["source_tool"] = "list-topics + search-topics-by-tag"
    # Do not expose the tag-search match as a second inventory topic row.
    cleaned_rows = []
    for row in rows:
        if row.get("source_tool") == "search-topics-by-tag":
            matched = any(other is not row and other.get("resource_type") == "topic"
                          and other.get("name") == row.get("name")
                          and other.get("cluster_id") == row.get("cluster_id")
                          and other.get("source_tool") != "search-topics-by-tag"
                          for other in rows)
            if matched:
                continue
        cleaned_rows.append(row)
    return cleaned_rows


def _extract_tags(obj: dict[str, Any]) -> list[str]:
    tags = obj.get("tags") or obj.get("tag_assignments") or obj.get("tagAssignments") or []
    found: list[str] = []
    if isinstance(tags, dict):
        for k, v in tags.items():
            if isinstance(v, (str, int, float)): found.append(f"{k}:{v}")
            elif isinstance(v, list): found.extend(f"{k}:{x}" for x in v)
            elif isinstance(v, dict): found.extend(f"{k}:{x}" for x in v.values() if isinstance(x, (str, int, float)))
    elif isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, str): found.append(tag)
            elif isinstance(tag, dict):
                key = tag.get("key") or tag.get("name") or tag.get("tag_name") or tag.get("tagName")
                val = tag.get("value") or tag.get("tag_value") or tag.get("tagValue")
                found.append(f"{key}:{val}" if key and val is not None else str(key or tag.get("name") or tag))
    return found


def _tag_owner(tags: list[str]) -> str | None:
    # Application ownership is tag-derived, never inferred from resource names.
    # Prefer explicit key:value ownership tags; otherwise a concrete assigned
    # tag name itself is the application/team label supplied by the catalog.
    for tag in tags:
        key, sep, val = tag.partition(":")
        if sep and key.strip().lower() in {"application", "app", "producer", "consumer", "owner", "team", "service", "workload"} and val.strip():
            return val.strip()
    reserved = {"dev", "test", "prod", "production", "development", "staging", "classification", "sample_tag"}
    for tag in tags:
        candidate = tag.strip()
        if candidate and candidate.lower() not in reserved and ":" not in candidate:
            return candidate
    return None


def classify_inventory(agent: dict[str, Any]) -> list[dict[str, Any]]:
    rows = _resource_rows(agent)
    envs: dict[str, dict[str, Any]] = {}
    clusters: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["resource_type"] == "environment" and row.get("resource_id"):
            parsed = parse_environment_name(row.get("name"))
            envs[row["resource_id"]] = {**parsed, "name": row.get("name"), "id": row["resource_id"]}
    for row in rows:
        if row["resource_type"] == "kafka_cluster" and row.get("resource_id"):
            parsed = parse_cluster_name(row.get("name"))
            eid = row.get("environment_id")
            parent = envs.get(eid, {})
            valid = bool(parsed.get("team") and parsed.get("environment"))
            validation = "pending_parent_environment" if not parent else "validated"
            if parent and (parent.get("team") != parsed.get("team") or parent.get("environment") != parsed.get("environment")):
                valid, validation = False, "parent_environment_mismatch"
            clusters[row["resource_id"]] = {**parsed, "organization": parent.get("organization"), "environment_id": eid,
                "classification": "classified" if valid else "unclassified", "parent_validation": validation,
                "owner_type": "platform", "owner": "platform"}
    for row in rows:
        typ = row["resource_type"]
        if typ == "environment":
            p = envs.get(row.get("resource_id"), {})
            row.update(p); row.update({"owner_type":"platform", "owner":"platform", "classification":"classified" if p.get("team") and p.get("environment") else "unclassified", "parent_validation":"not_applicable"})
        elif typ == "kafka_cluster":
            p = clusters.get(row.get("resource_id"), {})
            row.update(p)
        else:
            parent_cluster = clusters.get(row.get("cluster_id"), {})
            parent_env = envs.get(row.get("environment_id"), {})
            scope = parent_cluster or parent_env
            row.update({"organization":scope.get("organization"), "team":scope.get("team"), "environment":scope.get("environment"),
                        "classification":"classified" if scope.get("team") and scope.get("environment") else "unresolved",
                        "parent_validation":"inherited_from_cluster_id" if parent_cluster else ("inherited_from_environment_id" if parent_env else "parent_not_resolved")})
            owner = _tag_owner(row.get("tags", []))
            row["application_owner"] = owner
            row["owner_type"] = "application" if owner else "unassigned_application"
            row["owner"] = owner or "Unassigned application"
            # Keep platform scope and application identity distinct.
            if typ in {"topic", "connector", "consumer_group", "schema"}:
                row["application_role"] = "producer/consumer application" if owner else "not identified from tags"
    return rows


async def _discover_and_plan(question: str) -> dict[str, Any]:
    """Discover live tool schemas, ask Gemini to select relevant read-only calls, then execute."""
    if not all((ClientSession, StdioServerParameters, stdio_client)):
        raise FinOpsError("MCP SDK is unavailable.")
    if os.name == "nt":
        command, args = os.getenv("COMSPEC", "cmd.exe"), ["/d", "/s", "/c", "npx.cmd", "-y", MCP_PACKAGE, "--config", str(CONFIG_PATH)]
    else:
        command, args = os.getenv("CONFLUENT_MCP_COMMAND", "npx"), ["-y", MCP_PACKAGE, "--config", str(CONFIG_PATH)]
    params = StdioServerParameters(command=command, args=args, env=os.environ.copy(), cwd=str(PARENT_DIR))
    async with stdio_client(params, errlog=None) as (rs, ws):
        async with ClientSession(rs, ws) as session:
            await session.initialize()
            tool_response = await session.list_tools()
            all_tools = list(tool_response.tools)
            read_tools = [t for t in all_tools if getattr(t, "annotations", None) is None or getattr(t.annotations, "readOnlyHint", True) is not False]
            catalogue = [{"name":t.name,"description":t.description or "","inputSchema":_tool_schema(t)} for t in read_tools]
            # Gemini schema-aware planner is retained. The full-org traversal below is authoritative
            # and supplements the question plan to avoid partial inventories.
            plan = []
            if GOOGLE_API_KEY:
                client = genai.Client(api_key=GOOGLE_API_KEY)
                planner_prompt = "Choose relevant READ-ONLY MCP tools for the user question. Return JSON array of {tool,arguments,purpose}. Only use listed tool names and schema-declared arguments. Never call write/delete/create/update tools. Include all needed parent IDs only when present in known data.\nQUESTION: " + question + "\nTOOLS: " + json.dumps(catalogue, default=str)[:28000]
                try:
                    response = client.models.generate_content(model=GEMINI_MODEL, contents=planner_prompt,
                        config=types.GenerateContentConfig(response_mime_type="application/json", temperature=0.0, max_output_tokens=1800))
                    plan = json.loads(response.text or "[]")
                    if not isinstance(plan, list): plan = []
                except Exception as exc:
                    logger.warning("Schema-aware planning failed; using full inventory traversal: %s", exc)
            results, errors = [], []
            tool_map = {t.name:t for t in read_tools}
            async def call(name: str, args: dict[str, Any], purpose: str):
                tool=tool_map.get(name)
                if not tool: return None
                schema=_tool_schema(tool); props=schema.get("properties",{})
                safe={k:v for k,v in (args or {}).items() if k in props}
                try:
                    result=await session.call_tool(name, arguments=safe)
                    decoded=_decode_result(result)
                    results.append({"tool":name,"arguments":safe,"purpose":purpose,"result":decoded})
                    if getattr(result,"isError",False): errors.append({"tool":name,"error":str(decoded)[:1200]})
                    return decoded
                except Exception as exc:
                    errors.append({"tool":name,"error":f"{type(exc).__name__}: {exc}"}); return None
            # Core organization traversal.
            org=await call("list-organizations",{},"organization discovery")
            envdata=await call("list-environments",{},"environment discovery")
            envs=_extract_environment_records(envdata)
            # planner-suggested environment read call args are schema-validated and executed too.
            for env in envs:
                eid=env["id"]
                readtool=tool_map.get("read-environment")
                if readtool:
                    props=_tool_schema(readtool).get("properties",{})
                    key=next((k for k in ("environmentId","environment_id","id") if k in props),None)
                    if key: await call("read-environment",{key:eid},f"environment detail {eid}")
            clusters=[]
            for env in envs:
                eid=env["id"]
                tool=tool_map.get("list-clusters")
                if tool:
                    props=_tool_schema(tool).get("properties",{})
                    key=next((k for k in ("environment_id","environmentId") if k in props),None)
                    cl=await call("list-clusters",{key:eid} if key else {},f"clusters in {eid}")
                    clusters.extend(_extract_cluster_records(cl,eid))
            # Execute any planner calls that are read-only and not already represented.
            for item in plan:
                if not isinstance(item,dict): continue
                name=item.get("tool"); args=item.get("arguments") or {}
                # These tools are executed below with discovered parent IDs. Do not
                # execute planner copies without scope, which create duplicate
                # unassigned topic/connector rows.
                traversal_tools = {
                    "list-organizations", "list-environments", "read-environment",
                    "list-clusters", "list-topics", "list-connectors",
                    "list-consumer-groups", "list-compute-pools", "list-schemas",
                    "list-tags", "search-topics-by-tag",
                }
                if name in tool_map and name not in traversal_tools:
                    await call(name,args,str(item.get("purpose") or "question-specific read-only lookup"))
            # Always traverse child resource categories for every discovered cluster.
            for cluster in clusters:
                cid,eid=cluster.get("id"),cluster.get("environment_id")
                if not cid: continue
                for name in ("list-topics","list-connectors","list-consumer-groups"):
                    tool=tool_map.get(name)
                    if not tool: continue
                    props=_tool_schema(tool).get("properties",{})
                    args={}
                    for key in ("cluster_id","clusterId"):
                        if key in props: args[key]=cid
                    for key in ("environment_id","environmentId"):
                        if key in props and eid: args[key]=eid
                    await call(name,args,f"{name} for cluster {cid}")
            for env in envs:
                eid=env["id"]
                tag_result = None
                for name in ("list-compute-pools","list-schemas","list-tags"):
                    tool=tool_map.get(name)
                    if not tool: continue
                    props=_tool_schema(tool).get("properties",{})
                    key=next((k for k in ("environment_id","environmentId") if k in props),None)
                    result_value = await call(name,{key:eid} if key else {},f"{name} for environment {eid}")
                    if name == "list-tags":
                        tag_result = result_value
                # list-tags returns tag definitions, not resource assignments.
                # Use the schema-declared search-topics-by-tag tool to discover
                # actual topic assignments for each tag and environment.
                tag_names = _extract_tag_names(tag_result)
                search_tool = tool_map.get("search-topics-by-tag")
                if search_tool and tag_names:
                    props = _tool_schema(search_tool).get("properties", {})
                    tag_key = next((k for k in ("topicTag", "topic_tag", "tag") if k in props), None)
                    env_key = next((k for k in ("environment_id", "environmentId") if k in props), None)
                    limit_key = next((k for k in ("limit", "page_size", "pageSize") if k in props), None)
                    if tag_key:
                        for tag_name in tag_names:
                            search_args = {tag_key: tag_name}
                            if env_key:
                                search_args[env_key] = eid
                            if limit_key:
                                search_args[limit_key] = 500
                            await call("search-topics-by-tag", search_args,
                                       f"discover actual topic assignments for tag {tag_name} in {eid}")
            return {"tool_count":len(all_tools),"catalog":catalogue,"plan":plan,"results":results,"errors":errors,
                    "organizations":org,"environments":envs,"clusters":clusters}


def run_inventory_agents(question: str) -> dict[str, Any]:
    try:
        return asyncio.run(asyncio.wait_for(_discover_and_plan(question), timeout=MCP_TIMEOUT))
    except Exception as exc:
        raise FinOpsError(f"MCP inventory discovery failed: {type(exc).__name__}: {exc}") from exc


def fetch_billing(start_date: date, end_exclusive: date) -> list[dict[str, Any]]:
    if not CONFLUENT_API_KEY or not CONFLUENT_API_SECRET:
        raise FinOpsError("Confluent billing credentials are missing from the parent .env.")
    if end_exclusive <= start_date: raise FinOpsError("Billing end date must be later than start date.")
    session=requests.Session(); session.auth=(CONFLUENT_API_KEY,CONFLUENT_API_SECRET); session.headers.update({"Accept":"application/json"})
    rows=[]; current=start_date
    while current<end_exclusive:
        stop=min(current+timedelta(days=MAX_DAYS_PER_REQUEST),end_exclusive)
        params={"start_date":current.isoformat(),"end_date":stop.isoformat(),"page_size":1000}
        while True:
            response=session.get(BILLING_API_URL,params=params,timeout=HTTP_TIMEOUT); response.raise_for_status(); payload=response.json()
            rows.extend(x for x in payload.get("data",[]) if isinstance(x,dict))
            nxt=(payload.get("metadata") or {}).get("next")
            if not nxt: break
            params["page_token"]=nxt
        current=stop
    return rows


@st.cache_data(ttl=300,show_spinner=False)
def get_billing(start_iso: str,end_iso: str): return fetch_billing(date.fromisoformat(start_iso),date.fromisoformat(end_iso))


def normalize_billing(row: dict[str,Any]) -> dict[str,Any]:
    resource=row.get("resource") if isinstance(row.get("resource"),dict) else {}
    env=resource.get("environment") if isinstance(resource.get("environment"),dict) else {}
    return {"resource_id":resource.get("id") or row.get("resource_id") or row.get("resource.id"),
            "resource_name":resource.get("display_name") or row.get("resource_display_name") or row.get("resource.display_name"),
            "environment_id":env.get("id") or row.get("environment_id"),"product":row.get("product"),
            "line_type":row.get("line_type"),"amount":as_float(row.get("amount")),"quantity":row.get("quantity"),
            "unit":row.get("unit"),"start_date":row.get("start_date"),"end_date":row.get("end_date"),"raw":row}


def build_summary(billing_rows: list[dict[str,Any]], agent: dict[str,Any]) -> dict[str,Any]:
    inventory=classify_inventory(agent); by_id={r["resource_id"]:r for r in inventory if r.get("resource_id")}
    billing=[normalize_billing(r) for r in billing_rows]
    promo=[r for r in billing if "PROMO" in str(r.get("line_type") or "").upper()]
    nonpromo=[r for r in billing if r not in promo]
    groups={}
    for r in billing:
        rid=r.get("resource_id")
        if not rid: continue
        g=groups.setdefault(str(rid),{"resource_id":str(rid),"resource_name":r.get("resource_name"),"amount":0.0,"rows":0,"products":set()})
        g["amount"]+=r["amount"]; g["rows"]+=1
        if r.get("product"): g["products"].add(str(r["product"]))
    resources=[]
    for g in groups.values():
        inv=by_id.get(g["resource_id"],{})
        resources.append({**g,"products":sorted(g["products"]),"resource_type":inv.get("resource_type"),"team":inv.get("team"),
            "environment":inv.get("environment"),"owner":inv.get("owner"),"owner_type":inv.get("owner_type"),
            "match_status":"exact resource ID match" if inv else ("unmatched" if by_id else "inventory matching unavailable")})
    resources.sort(key=lambda x:x["amount"],reverse=True)
    products={}
    for r in billing: products[r.get("product") or "Unspecified"]=products.get(r.get("product") or "Unspecified",0)+r["amount"]
    return {"inventory":inventory,"inventory_by_id":by_id,"billing":billing,"resources":resources,
            "billing_count":len(billing),"gross":sum(r["amount"] for r in nonpromo),"credits":sum(r["amount"] for r in promo),
            "net":sum(r["amount"] for r in billing),"products":dict(sorted(products.items(),key=lambda x:x[1],reverse=True)),
            "unmatched":[r for r in resources if r["match_status"]=="unmatched"],"unallocated":[r for r in billing if not r.get("resource_id") or r in promo],"agent":agent}


def _cluster_scope(question: str, summary: dict[str,Any]) -> dict[str,Any] | None:
    q=question.lower()
    if not any(x in q for x in ("cluster", "clusters")): return None
    clusters=[r for r in summary["inventory"] if r["resource_type"]=="kafka_cluster"]
    for c in clusters:
        if c.get("name") and c["name"].lower() in q: return c
    ids=[c for c in clusters if c.get("resource_id") and c["resource_id"].lower() in q]
    return ids[0] if len(ids)==1 else None


def _cluster_cost_context(question: str, summary: dict[str,Any]) -> str:
    cluster=_cluster_scope(question,summary)
    if not cluster: return ""
    cid=cluster.get("resource_id")
    children=[r for r in summary["inventory"] if r.get("cluster_id")==cid and r["resource_type"]=="topic"]
    ids={cluster.get("resource_id")} | {r.get("resource_id") for r in children if r.get("resource_id")}
    charges=[r for r in summary["resources"] if r["resource_id"] in ids]
    total=sum(r["amount"] for r in charges)
    return ("\nCLUSTER COST SCOPE (cluster plus its child topics):\n"
        f"Cluster: {cluster.get('name')} ({cid}); child topics discovered: {len(children)}.\n"
        f"Exact-ID billed resources in this scope: {json.dumps(charges,default=str)}\n"
        f"Scope total from matching billing resource IDs only: {money(total)}.\n"
        "Do not distribute cluster-level charges to topics. Topic rows are included only when billing exposes their exact resource IDs.")


SYSTEM_PROMPT="""You are a Confluent Cloud FinOps analyst. Use only live billing and MCP data. Billing line items are the financial source of truth; inventory is not a charge. Python totals are authoritative.
OWNERSHIP MODEL: Environments use {organization}-{team}-{environment}; Kafka clusters use {team}-src-{environment}-clst. These two resource types are platform-owned. The environment convention extracts organization/team/environment. Cluster convention extracts team/environment. Topics, connectors, schemas, consumer groups and other application resources do NOT use naming conventions: use their actual tag assignments for application grouping, producer/consumer identity and ownership. Do not infer app/team from topic names. Preserve platform scope separately from application owner.
HIERARCHY: topics/connectors inherit cluster/environment scope only by exact parent cluster ID; environment-scoped resources inherit by exact environment ID. When user asks for a cluster's billing, include the cluster billing record and all topics inside it as scope. Add topic-specific billing only if the Billing API explicitly returns the exact topic resource ID. Never split cluster charges across topics or duplicate cluster cost per topic.
BILLING: match billing to inventory only by exact resource ID. Preserve unmatched/historical billing, credits, adjustments, and rows without IDs. Do not allocate unmatched costs. Distinguish actual billed amounts from estimates. Never invent costs, IDs, resource metadata, metrics or savings. Explain coverage gaps. Never reveal secrets."""


def _context(summary: dict[str,Any], question: str) -> str:
    inv=[]
    for r in summary["inventory"][:MAX_CONTEXT_ROWS]:
        inv.append({k:r.get(k) for k in ("resource_type","resource_id","name","environment_id","cluster_id","organization","team","environment","owner","owner_type","application_role","tags","classification","parent_validation")})
    data={"billing_period":"selected in sidebar","gross":summary["gross"],"credits":summary["credits"],"net":summary["net"],
          "product_totals":summary["products"],"billing_resource_totals":summary["resources"],"unmatched_billing":summary["unmatched"],
          "unallocated_billing":summary["unallocated"],"inventory":inv,"mcp_tool_count":summary["agent"].get("tool_count"),
          "mcp_plan":summary["agent"].get("plan"),"mcp_errors":summary["agent"].get("errors")}
    return json.dumps(data,ensure_ascii=False,default=str)[:150000] + _cluster_cost_context(question,summary)


def generate_answer(question: str, context: str) -> str:
    if not GOOGLE_API_KEY: raise FinOpsError("GOOGLE_API_KEY is missing from finops-chatbot/.env.")
    client=genai.Client(api_key=GOOGLE_API_KEY)
    response=client.models.generate_content(model=GEMINI_MODEL,contents=f"{SYSTEM_PROMPT}\n\nLIVE DATA:\n{context}\n\nQUESTION:\n{question}",
        config=types.GenerateContentConfig(temperature=0.15,max_output_tokens=2600))
    if not getattr(response,"text",None): raise FinOpsError("Gemini returned an empty response.")
    return response.text.strip()


def render_inventory(summary: dict[str,Any]):
    st.subheader("Organization inventory")
    df=pd.DataFrame([{"Type":r.get("resource_type"),"Name":r.get("name"),"Resource ID":r.get("resource_id"),
        "Environment ID":r.get("environment_id"),"Cluster ID":r.get("cluster_id"),"Team / scope":r.get("team"),
        "Environment":r.get("environment"),"Owner type":r.get("owner_type"),"Application owner (tag)":r.get("application_owner"),
        "Tags":", ".join(r.get("tags",[])),"Classification":r.get("classification")} for r in summary["inventory"]])
    if not df.empty: st.dataframe(df,width="stretch",hide_index=True)
    else: st.info("No inventory records were returned.")


def render_billing(summary: dict[str,Any]):
    st.subheader("Billing overview")
    c1,c2,c3,c4=st.columns(4)
    c1.metric("Gross charges",money(summary["gross"])); c2.metric("Credits",money(summary["credits"])); c3.metric("Net",money(summary["net"])); c4.metric("Line items",str(summary["billing_count"]))
    if summary["products"]: st.dataframe(pd.DataFrame([{"Product":k,"Amount":v} for k,v in summary["products"].items()]),width="stretch",hide_index=True)
    if summary["resources"]: st.dataframe(pd.DataFrame([{"Resource ID":r["resource_id"],"Name":r.get("resource_name"),"Type":r.get("resource_type"),"Amount":r["amount"],"Team":r.get("team"),"Environment":r.get("environment"),"Owner":r.get("owner"),"Match":r["match_status"]} for r in summary["resources"]]),width="stretch",hide_index=True)
    with st.expander(f"Unmatched billing ({len(summary['unmatched'])})"):
        if summary["unmatched"]:
            st.dataframe(pd.DataFrame(summary["unmatched"]), width="stretch", hide_index=True)
        else:
            st.info("No unmatched billing records for the selected period.")

    with st.expander(f"Unallocated billing rows ({len(summary['unallocated'])})"):
        if summary["unallocated"]:
            st.dataframe(pd.DataFrame(summary["unallocated"]), width="stretch", hide_index=True)
        else:
            st.info("No unallocated billing records for the selected period.")


def persist_history(messages: list[dict[str,str]]):
    path=HISTORY_DIR/f"chat_{date.today().isoformat()}.json"; tmp=path.with_suffix(".tmp")
    tmp.write_text(json.dumps(messages,ensure_ascii=False,indent=2),encoding="utf-8"); tmp.replace(path)


def main():
    st.set_page_config(page_title="Confluent FinOps Intelligence",layout="wide")
    st.title("Confluent FinOps Intelligence Chatbot")
    st.caption("Organization-wide inventory, tag-based application ownership and exact-ID billing reconciliation.")
    with st.sidebar:
        st.header("FinOps settings"); st.caption(f"MCP config: {'Found' if CONFIG_PATH.is_file() else 'Missing'}")
        today=date.today(); start=st.date_input("Start date (inclusive)",value=today.replace(day=1)); end=st.date_input("End date (inclusive)",value=today)
        if st.button("Refresh backend data"): get_billing.clear(); st.rerun()
        st.caption("Cluster/environment ownership is platform; application resource ownership is tag-based.")
    if end<start: st.error("End date cannot be earlier than start date."); return
    if "messages" not in st.session_state: st.session_state.messages=[]
    for m in st.session_state.messages:
        with st.chat_message(m["role"]): st.markdown(m["content"])
    q=st.chat_input("Ask about spend, resource ownership, cluster costs, topics, connectors, tags, or optimization...")
    if not q: return
    st.session_state.messages.append({"role":"user","content":q})
    with st.chat_message("user"): st.markdown(q)
    with st.chat_message("assistant"):
        try:
            with st.spinner("Retrieving billing records..."):
                billing=get_billing(start.isoformat(),(end+timedelta(days=1)).isoformat())
            with st.spinner("Discovering MCP schemas and traversing the organization..."):
                agent=run_inventory_agents(q)
            summary=build_summary(billing,agent)
            render_billing(summary); render_inventory(summary)
            with st.expander("MCP schema-aware execution trace",expanded=False):
                st.write(f"Discovered {agent['tool_count']} MCP tools.")
                st.markdown("**Gemini tool plan**"); st.json(agent.get("plan",[]))
                st.markdown("**Executed read-only calls**"); st.json(agent.get("results",[]))
                if agent.get("errors"): st.markdown("**Tool errors**"); st.json(agent["errors"])
                st.dataframe(pd.DataFrame([{"Tool":t["name"],"Description":t["description"],"Input schema":json.dumps(t["inputSchema"],ensure_ascii=False)} for t in agent.get("catalog",[])]),width="stretch",hide_index=True)
            with st.spinner("Reconciling costs and generating FinOps analysis..."):
                answer=generate_answer(q,_context(summary,q))
            st.markdown(answer); st.session_state.messages.append({"role":"assistant","content":answer}); persist_history(st.session_state.messages)
        except Exception as exc:
            msg=f"Unable to complete FinOps analysis: {type(exc).__name__}: {exc}"; st.error(msg); logger.exception("FinOps request failed")
            st.session_state.messages.append({"role":"assistant","content":msg}); persist_history(st.session_state.messages)

if __name__=="__main__": main()
