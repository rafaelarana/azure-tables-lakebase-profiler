#!/usr/bin/env python3
"""Azure Table Storage profiler for Lakebase migration sizing.

Measures the size, shape and activity of the tables in one storage account and
packages them in one zip used to size and cost a move to Databricks Lakebase.

Read-only. It exports counts, sizes, type statistics and property names only,
never data values; partition keys are not exported, and ``--redact-names``
replaces table and property names with stable hashes.

What it measures
----------------
Data plane (Table service REST API), per table:
  * Key scan (``$select=PartitionKey,RowKey,Timestamp``, up to ``--max-scan``
    entities): exact entity count, partitions, entities per partition (hot
    partition share), entities changed in the last 1/7/30 days.
  * Sample (first ``--sample`` entities, all properties): average/p95/max entity
    size (Azure billing formula), estimated Postgres row size, property count,
    sparsity, type mix, type drift, case-variant names, large values,
    soft-delete flags.
Control plane (Azure Monitor, optional, needs ``az`` CLI login with Reader on
the storage account):
  * TableCapacity, TableCount, TableEntityCount (account level).
  * Transactions by API name over ``--days`` days: average and peak (5-minute)
    read and write operations per second.

Authentication (data plane), ``--auth``:
  auto (default)  first found: AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_KEY,
                  AZURE_STORAGE_CONNECTION_STRING, then a service principal from
                  AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET
  sas | key       force the SAS token or account key from the environment
  az              Entra ID: signed-in Azure CLI user
  sp              Entra ID: service principal (client secret, env vars above)
  mi              Entra ID: managed identity (Azure VM, App Service, Functions,
                  Container Apps, Cloud Shell); AZURE_CLIENT_ID = user-assigned
  default         Entra ID: azure-identity DefaultAzureCredential (pip install azure-identity)
Entra ID identities need the "Storage Table Data Reader" role on the account.
Azure Monitor (``--subscription`` + ``--resource-group``) needs Reader on the
account and an Entra token for Resource Manager: the ``--auth`` credential when
it is Entra, otherwise ``--metrics-auth`` (default ``az``).

Usage
-----
  export AZURE_STORAGE_SAS_TOKEN='sv=...&sig=...'
  python3 azure_tables_profiler.py --account mystorageacct \
      --resource-group my-rg --subscription <sub-id> --out ./profile

Outputs (in --out): profile.json (everything), tables.csv, account_inputs.csv,
summary.md, and next to the folder a package zip with those four files plus
MANIFEST.json (checksums). Send the zip to Databricks: it is everything the
Lakebase calculator needs.
"""

from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import hmac
import json
import os
import random
import shutil
import statistics
import subprocess
import sys
import time
import zipfile
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import formatdate
from pathlib import Path
from urllib.parse import quote, urlencode, urlparse

import requests

VERSION = "1.0.0"
API_VERSION = "2020-12-06"
PAGE = 1000
RETRIABLE = {408, 429, 500, 502, 503, 504}
SYSTEM = ("PartitionKey", "RowKey", "Timestamp")
SOFT_DELETE_HINTS = ("isdeleted", "deleted", "isactive", "active", "status", "removed")
LARGE_VALUE_BYTES = 8 * 1024  # values above this are TOASTed in Postgres

# Column order of tables.csv == "Tables" tab of the calculator. Do not reorder.
TABLE_COLUMNS = [
    "table",
    "entities",
    "scan_complete",
    "partitions",
    "max_entities_per_partition",
    "hot_partition_share",
    "avg_entity_bytes",
    "p95_entity_bytes",
    "max_entity_bytes",
    "est_pg_row_bytes",
    "est_azure_mb",
    "est_pg_mb",
    "est_raw_json_mb",
    "properties",
    "avg_properties_per_entity",
    "sparsity",
    "drift_properties",
    "case_variant_properties",
    "large_value_properties",
    "binary_properties",
    "datetime_properties",
    "soft_delete_candidates",
    "changed_1d",
    "changed_7d",
    "changed_30d",
    "oldest_timestamp",
    "newest_timestamp",
    "sampled_entities",
]


# ---------------------------------------------------------------------------
# Table service client (read-only, requests only)
# ---------------------------------------------------------------------------


class TableClient:
    def __init__(self, account, endpoint=None, key=None, sas=None, entra=None, timeout=60):
        self.account = account
        self.endpoint = (endpoint or f"https://{account}.table.core.windows.net").rstrip("/")
        self.key, self.sas, self.entra = key, (sas or "").lstrip("?"), entra
        self.timeout = timeout
        self.session = requests.Session()
        self.requests_made = 0

    def _headers(self, url, metadata):
        date = formatdate(usegmt=True)
        h = {
            "Accept": f"application/json;odata={metadata}",
            "x-ms-version": API_VERSION,
            "x-ms-date": date,
            "DataServiceVersion": "3.0;NetFx",
            "MaxDataServiceVersion": "3.0;NetFx",
            "User-Agent": f"azure-tables-lakebase-profiler/{VERSION}",
        }
        if self.entra:
            h["Authorization"] = f"Bearer {self.entra.token(STORAGE_RESOURCE)}"
        elif not self.sas:
            sts = f"{date}\n/{self.account}{urlparse(url).path or '/'}"
            sig = hmac.new(base64.b64decode(self.key), sts.encode(), hashlib.sha256).digest()
            h["Authorization"] = f"SharedKeyLite {self.account}:{base64.b64encode(sig).decode()}"
        return h

    def get(self, path, params, metadata="fullmetadata"):
        url = f"{self.endpoint}/{path}"
        q = urlencode(params, quote_via=quote, safe="$'(),")
        if self.sas:
            q = f"{q}&{self.sas}" if q else self.sas
        full = f"{url}?{q}" if q else url
        delay = 1.0
        for attempt in range(7):
            try:
                r = self.session.get(full, headers=self._headers(url, metadata), timeout=(10, self.timeout))
            except requests.RequestException as exc:
                if attempt == 6:
                    raise RuntimeError(f"request failed: {exc}") from exc
                time.sleep(delay + random.uniform(0, delay / 2))
                delay = min(delay * 2, 30)
                continue
            self.requests_made += 1
            if r.status_code < 300:
                return r
            if r.status_code in RETRIABLE and attempt < 6:
                ra = r.headers.get("Retry-After")
                time.sleep(float(ra) if ra and ra.isdigit() else delay)
                delay = min(delay * 2, 30)
                continue
            try:
                err = r.json().get("odata.error", {})
                msg = f"{err.get('code')}: {err.get('message', {}).get('value')}"
            except ValueError:
                msg = r.text[:300]
            raise RuntimeError(f"HTTP {r.status_code} on {path}: {msg}")
        raise RuntimeError("unreachable")

    def list_tables(self):
        names, params = [], {}
        while True:
            r = self.get("Tables", params, metadata="nometadata")
            names += [t["TableName"] for t in r.json().get("value", [])]
            nxt = r.headers.get("x-ms-continuation-NextTableName")
            if not nxt:
                return names
            params = {"NextTableName": nxt}

    def pages(self, table, select=None, metadata="fullmetadata"):
        params = {"$top": str(PAGE)}
        if select:
            params["$select"] = select
        token = None
        while True:
            p = dict(params)
            if token:
                p["NextPartitionKey"] = token[0]
                if token[1]:
                    p["NextRowKey"] = token[1]
            r = self.get(f"{table}()", p, metadata=metadata)
            pk = r.headers.get("x-ms-continuation-NextPartitionKey")
            token = (pk, r.headers.get("x-ms-continuation-NextRowKey", "")) if pk else None
            yield r.json().get("value", [])
            if not token:
                return


# ---------------------------------------------------------------------------
# Size models
# ---------------------------------------------------------------------------


def edm_type(entity, name):
    t = entity.get(f"{name}@odata.type")
    if t:
        return t
    v = entity[name]
    if isinstance(v, bool):
        return "Edm.Boolean"
    if isinstance(v, int):
        return "Edm.Int32" if -(2**31) <= v < 2**31 else "Edm.Int64"
    if isinstance(v, float):
        return "Edm.Double"
    return "Edm.String"


def user_props(entity):
    return [k for k in entity if "@" not in k and not k.startswith("odata.") and k not in SYSTEM]


def value_bytes(edm, value):
    """Return (azure_bytes, pg_bytes) for one property value."""
    if value is None:
        return 0, 0
    if edm == "Edm.String":
        s = str(value)
        return 2 * len(s) + 4, len(s.encode("utf-8")) + (1 if len(s) < 127 else 4)
    if edm == "Edm.Binary":
        n = len(base64.b64decode(value)) if value else 0
        return n + 4, n + (1 if n < 127 else 4)
    fixed = {
        "Edm.Int32": (4, 8),  # mapped to bigint
        "Edm.Int64": (8, 8),
        "Edm.Double": (8, 8),
        "Edm.Boolean": (1, 1),
        "Edm.DateTime": (8, 8),
        "Edm.Guid": (16, 16),
    }
    return fixed.get(edm, (8, 8))


def entity_sizes(entity):
    """Azure billed size (documented formula) and estimated Postgres heap row size."""
    pk, rk = entity.get("PartitionKey", ""), entity.get("RowKey", "")
    azure = 4 + (len(pk) + len(rk)) * 2 + 8  # + Timestamp (DateTime)
    # Postgres: tuple header 23 + item pointer 4, keys as text, Timestamp timestamptz.
    pg = 27 + len(pk.encode()) + len(rk.encode()) + 2 + 8
    props = user_props(entity)
    pg += (len(props) + 3 + 7) // 8  # null bitmap
    for name in props:
        t = edm_type(entity, name)
        a, p = value_bytes(t, entity[name])
        azure += 8 + 2 * len(name) + a
        pg += p
    return azure, pg + (-pg % 8)  # MAXALIGN


# ---------------------------------------------------------------------------
# Per-table profiling
# ---------------------------------------------------------------------------


def parse_ts(value):
    v = value.rstrip("Z")
    if "." in v:
        head, frac = v.split(".", 1)
        v = f"{head}.{frac[:6].ljust(6, '0')}"
    return datetime.fromisoformat(v).replace(tzinfo=timezone.utc)


def scan_keys(client, table, max_scan, now):
    count, per_partition = 0, Counter()
    changed = {1: 0, 7: 0, 30: 0}
    oldest = newest = None
    complete = True
    for page in client.pages(table, select="PartitionKey,RowKey,Timestamp", metadata="nometadata"):
        for e in page:
            count += 1
            per_partition[e["PartitionKey"]] += 1
            ts = parse_ts(e["Timestamp"])
            oldest = ts if oldest is None or ts < oldest else oldest
            newest = ts if newest is None or ts > newest else newest
            age = now - ts
            for d in changed:
                if age <= timedelta(days=d):
                    changed[d] += 1
        if max_scan and count >= max_scan:
            complete = False
            break
    return count, complete, per_partition, changed, oldest, newest


def sample_entities(client, table, n):
    out = []
    for page in client.pages(table):
        out += page
        if len(out) >= n:
            return out[:n]
    return out


def profile_table(client, table, args, now):
    t0 = time.time()
    count, complete, per_part, changed, oldest, newest = (0, True, Counter(), {1: 0, 7: 0, 30: 0}, None, None)
    if args.max_scan != 0:
        count, complete, per_part, changed, oldest, newest = scan_keys(client, table, args.max_scan, now)
    sample = sample_entities(client, table, args.sample)
    if args.max_scan == 0:
        count, complete = len(sample), len(sample) < args.sample

    az_sizes, pg_sizes, prop_counts, json_sizes = [], [], [], []
    types = defaultdict(Counter)
    first_spelling = {}
    case_variants, large, soft = set(), set(), set()
    for e in sample:
        a, p = entity_sizes(e)
        az_sizes.append(a)
        pg_sizes.append(p)
        props = user_props(e)
        prop_counts.append(len(props))
        # Size of the full property bag as JSON (the optional _raw_properties jsonb column).
        json_sizes.append(len(json.dumps({k: e[k] for k in props}, ensure_ascii=False).encode()))
        for name in props:
            t = edm_type(e, name)
            types[name][t] += 1
            low = name.lower()
            if first_spelling.setdefault(low, name) != name:
                case_variants.add(name)
            if value_bytes(t, e[name])[1] > LARGE_VALUE_BYTES:
                large.add(name)
            if t == "Edm.Boolean" and low in SOFT_DELETE_HINTS:
                soft.add(name)

    union = len(types)
    avg_props = statistics.mean(prop_counts) if prop_counts else 0
    type_mix = Counter()
    for c in types.values():
        type_mix.update({t: 1 for t in c})
    avg_az = statistics.mean(az_sizes) if az_sizes else 0
    avg_pg = statistics.mean(pg_sizes) if pg_sizes else 0
    parts = len(per_part) if per_part else len({e["PartitionKey"] for e in sample})
    max_pp = max(per_part.values()) if per_part else 0
    row = {
        "table": table,
        "entities": count,
        "scan_complete": complete,
        "partitions": parts,
        "max_entities_per_partition": max_pp,
        "hot_partition_share": round(max_pp / count, 4) if count else 0,
        "avg_entity_bytes": round(avg_az),
        "p95_entity_bytes": round(sorted(az_sizes)[int(0.95 * (len(az_sizes) - 1))]) if az_sizes else 0,
        "max_entity_bytes": max(az_sizes) if az_sizes else 0,
        "est_pg_row_bytes": round(avg_pg),
        "est_azure_mb": round(count * avg_az / 1e6, 3),
        "est_pg_mb": round(count * avg_pg / 1e6, 3),
        "est_raw_json_mb": round(count * (statistics.mean(json_sizes) if json_sizes else 0) / 1e6, 3),
        "properties": union,
        "avg_properties_per_entity": round(avg_props, 1),
        "sparsity": round(1 - avg_props / union, 3) if union else 0,
        "drift_properties": sum(1 for c in types.values() if len(c) > 1),
        "case_variant_properties": len(case_variants),
        "large_value_properties": len(large),
        "binary_properties": type_mix.get("Edm.Binary", 0),
        "datetime_properties": type_mix.get("Edm.DateTime", 0),
        "soft_delete_candidates": len(soft),
        "changed_1d": changed[1],
        "changed_7d": changed[7],
        "changed_30d": changed[30],
        "oldest_timestamp": oldest.isoformat() if oldest else "",
        "newest_timestamp": newest.isoformat() if newest else "",
        "sampled_entities": len(sample),
    }
    detail = {
        "type_mix": dict(type_mix),
        "drift": {n: dict(c) for n, c in types.items() if len(c) > 1},
        "soft_delete_names": sorted(soft),
        "seconds": round(time.time() - t0, 1),
    }
    return row, detail, sorted(types)


# ---------------------------------------------------------------------------
# Azure Monitor (optional)
# ---------------------------------------------------------------------------

STORAGE_RESOURCE = "https://storage.azure.com/"
ARM_RESOURCE = "https://management.azure.com/"
ENTRA_MODES = ("az", "sp", "mi", "default")


class EntraCredential:
    """Microsoft Entra ID access tokens, cached and refreshed before expiry.

    Modes:
      az       token of the signed-in Azure CLI user (``az login``)
      sp       service principal with a client secret: AZURE_TENANT_ID, AZURE_CLIENT_ID,
               AZURE_CLIENT_SECRET (optional AZURE_AUTHORITY_HOST for sovereign clouds)
      mi       managed identity: Azure VM/VMSS (IMDS), App Service / Functions / Container Apps
               (IDENTITY_ENDPOINT), Cloud Shell (MSI_ENDPOINT); AZURE_CLIENT_ID selects a
               user-assigned identity
      default  azure-identity DefaultAzureCredential (needs ``pip install azure-identity``):
               environment, workload identity, managed identity, Azure CLI, VS Code, ...
    """

    def __init__(self, mode):
        if mode not in ENTRA_MODES:
            raise ValueError(f"unknown Entra mode {mode}")
        self.mode = mode
        self._cache = {}
        self._default = None
        if mode == "sp":
            missing = [v for v in ("AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET") if not os.environ.get(v)]
            if missing:
                sys.exit(f"--auth sp needs {', '.join(missing)}")
        if mode == "default":
            try:
                from azure.identity import DefaultAzureCredential
            except ImportError:
                sys.exit("--auth default needs: pip install azure-identity")
            self._default = DefaultAzureCredential()

    def token(self, resource):
        tok, expires = self._cache.get(resource, (None, 0))
        if tok and time.time() < expires - 300:
            return tok
        tok, expires = self._fetch(resource)
        self._cache[resource] = (tok, expires)
        return tok

    def _fetch(self, resource):
        if self.mode == "az":
            t = az_json(["account", "get-access-token", "--resource", resource])
            return t["accessToken"], float(t.get("expires_on") or time.time() + 1800)
        if self.mode == "default":
            t = self._default.get_token(resource + ".default")
            return t.token, float(t.expires_on)
        if self.mode == "sp":
            host = os.environ.get("AZURE_AUTHORITY_HOST", "https://login.microsoftonline.com").rstrip("/")
            r = requests.post(
                f"{host}/{os.environ['AZURE_TENANT_ID']}/oauth2/v2.0/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": os.environ["AZURE_CLIENT_ID"],
                    "client_secret": os.environ["AZURE_CLIENT_SECRET"],
                    "scope": resource + ".default",
                },
                timeout=30,
            )
        else:  # managed identity
            params = {"resource": resource}
            if os.environ.get("AZURE_CLIENT_ID"):
                params["client_id"] = os.environ["AZURE_CLIENT_ID"]
            if os.environ.get("IDENTITY_ENDPOINT") and os.environ.get("IDENTITY_HEADER"):
                r = requests.get(os.environ["IDENTITY_ENDPOINT"], params={**params, "api-version": "2019-08-01"},
                                 headers={"X-IDENTITY-HEADER": os.environ["IDENTITY_HEADER"]}, timeout=30)
            elif os.environ.get("MSI_ENDPOINT"):
                r = requests.get(os.environ["MSI_ENDPOINT"], params=params, headers={"Metadata": "true"}, timeout=30)
            else:
                r = requests.get("http://169.254.169.254/metadata/identity/oauth2/token",
                                 params={**params, "api-version": "2018-02-01"}, headers={"Metadata": "true"}, timeout=10)
        if r.status_code >= 300:
            raise RuntimeError(f"Entra token ({self.mode}) failed: HTTP {r.status_code} {r.text[:300]}")
        body = r.json()
        expires = body.get("expires_on") or (time.time() + float(body.get("expires_in", 1800)))
        return body["access_token"], float(expires)


def arm_get(cred, path, params):
    """GET on Azure Resource Manager with retries; returns parsed JSON."""
    delay = 1.0
    for attempt in range(6):
        r = requests.get(f"https://management.azure.com{path}", params=params,
                         headers={"Authorization": f"Bearer {cred.token(ARM_RESOURCE)}"}, timeout=60)
        if r.status_code < 300:
            return r.json()
        if r.status_code in RETRIABLE and attempt < 5:
            time.sleep(delay)
            delay = min(delay * 2, 30)
            continue
        try:
            err = r.json().get("error", {})
            msg = f"{err.get('code')}: {err.get('message')}"
        except ValueError:
            msg = r.text[:300]
        raise RuntimeError(f"Azure Resource Manager HTTP {r.status_code}: {msg}")
    raise RuntimeError("unreachable")


READ_PREFIXES = ("Query", "Get", "List")
WRITE_PREFIXES = ("Insert", "Update", "Merge", "Delete", "Replace", "EntityGroup", "Batch")


def az_json(args):
    out = subprocess.run(["az", *args, "-o", "json"], capture_output=True, text=True, timeout=300)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip()[:500])
    return json.loads(out.stdout or "null")


def monitor_metrics(cred, resource_id, days):
    """Azure Monitor metrics + account settings via the Resource Manager REST API (Reader role)."""
    metrics_path = f"{resource_id}/tableServices/default/providers/Microsoft.Insights/metrics"
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    start = end - timedelta(days=days)
    timespan = f"{start.strftime('%Y-%m-%dT%H:%M:%SZ')}/{end.strftime('%Y-%m-%dT%H:%M:%SZ')}"
    result = {"window_days": days, "start": start.isoformat(), "end": end.isoformat()}

    cap = arm_get(cred, metrics_path, {
        "api-version": "2018-01-01", "metricnames": "TableCapacity,TableCount,TableEntityCount",
        "aggregation": "Average", "interval": "PT1H", "timespan": timespan,
    })
    for v in cap["value"]:
        pts = [x["average"] for ts in v["timeseries"] for x in ts["data"] if x.get("average") is not None]
        result[v["name"]["value"]] = pts[-1] if pts else None

    tx = arm_get(cred, metrics_path, {
        "api-version": "2018-01-01", "metricnames": "Transactions", "aggregation": "Total",
        "interval": "PT5M", "timespan": timespan, "$filter": "ApiName eq '*'", "top": "100",
    })
    per_api, read_bins, write_bins = {}, defaultdict(float), defaultdict(float)
    for ts in tx["value"][0]["timeseries"]:
        api = ts["metadatavalues"][0]["value"] if ts["metadatavalues"] else "Unknown"
        total = sum(x.get("total") or 0 for x in ts["data"])
        per_api[api] = total
        bucket = read_bins if api.startswith(READ_PREFIXES) else write_bins if api.startswith(WRITE_PREFIXES) else None
        if bucket is not None:
            for x in ts["data"]:
                bucket[x["timeStamp"]] += x.get("total") or 0
    # Monthly transactions by billing class (Azure Table pricing meters).
    month_factor = 30.4375 / days
    def cls(api):
        if api.startswith(("EntityGroup", "Batch")):
            return "batch"
        if api in ("QueryEntity", "QueryEntities"):
            return "read"
        if api.startswith(WRITE_PREFIXES):
            return "write"
        return "other"  # QueryTables, Create/DeleteTable, properties, preflight
    monthly = defaultdict(float)
    for api, total in per_api.items():
        monthly[cls(api)] += total * month_factor
    try:
        sa = arm_get(cred, resource_id, {"api-version": "2023-01-01"})
        acct = {
            "sku": (sa.get("sku") or {}).get("name"),
            "location": sa.get("location"),
            "tableKeyType": (((sa.get("properties") or {}).get("encryption") or {}).get("services") or {})
            .get("table", {}).get("keyType"),
        }
    except RuntimeError:
        acct = {}
    result.update({
        "storage_sku": (acct.get("sku") or "").replace("Standard_", "").replace("Premium_", ""),
        "region": acct.get("location") or "",
        # "Account" = table encrypted with an account-scoped key: higher transaction prices.
        "table_encryption": "Account" if acct.get("tableKeyType") == "Account" else "Service",
        "monthly_read_tx": round(monthly["read"]),
        "monthly_write_tx": round(monthly["write"]),
        "monthly_batch_tx": round(monthly["batch"]),
        "monthly_other_tx": round(monthly["other"]),
    })
    seconds = days * 86400
    reads = sum(v for k, v in per_api.items() if k.startswith(READ_PREFIXES))
    writes = sum(v for k, v in per_api.items() if k.startswith(WRITE_PREFIXES))
    result.update({
        "transactions_by_api": per_api,
        "read_ops_total": reads,
        "write_ops_total": writes,
        "avg_read_ops_per_sec": round(reads / seconds, 4),
        "avg_write_ops_per_sec": round(writes / seconds, 4),
        "peak5m_read_ops_per_sec": round(max(read_bins.values(), default=0) / 300, 4),
        "peak5m_write_ops_per_sec": round(max(write_bins.values(), default=0) / 300, 4),
        "batch_transactions": sum(v for k, v in per_api.items() if k.startswith(("EntityGroup", "Batch"))),
    })
    return result


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def credentials(args):
    """Resolve the data-plane credential -> (TableClient kwargs, label)."""
    mode = args.auth
    if mode in ENTRA_MODES:
        return {"entra": EntraCredential(mode)}, f"entra-{mode}"
    cs = os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")
    parts = dict(p.split("=", 1) for p in cs.split(";") if "=" in p)
    if cs:
        args.account = args.account or parts.get("AccountName")
        args.endpoint = args.endpoint or parts.get("TableEndpoint")
    sas = os.environ.get("AZURE_STORAGE_SAS_TOKEN") or parts.get("SharedAccessSignature")
    key = os.environ.get("AZURE_STORAGE_KEY") or parts.get("AccountKey")
    if mode in ("auto", "sas") and sas:
        return {"sas": sas}, "sas"
    if mode in ("auto", "key") and key:
        return {"key": key}, "account_key"
    if mode == "auto" and all(os.environ.get(v) for v in ("AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET")):
        return {"entra": EntraCredential("sp")}, "entra-sp"
    sys.exit(
        f"No credential for --auth {mode}. Options: AZURE_STORAGE_SAS_TOKEN, AZURE_STORAGE_KEY, "
        "AZURE_STORAGE_CONNECTION_STRING, or Entra ID with --auth az | sp | mi | default "
        "(needs the 'Storage Table Data Reader' role)."
    )


def redactor(enabled):
    def r(name):
        return "t_" + hashlib.sha256(name.encode()).hexdigest()[:10] if enabled else name
    return r


def account_inputs(rows, metrics):
    total = sum(r["entities"] for r in rows)
    def wavg(key):
        return round(sum(r[key] * r["entities"] for r in rows) / total, 1) if total else 0
    out = {
        "tables": len(rows),
        "total_entities": total,
        "all_scans_complete": all(r["scan_complete"] for r in rows),
        "est_azure_mb": round(sum(r["est_azure_mb"] for r in rows), 3),
        "est_pg_mb": round(sum(r["est_pg_mb"] for r in rows), 3),
        "est_raw_json_mb": round(sum(r["est_raw_json_mb"] for r in rows), 3),
        "avg_entity_bytes": wavg("avg_entity_bytes"),
        "largest_table_entities": max((r["entities"] for r in rows), default=0),
        "max_properties_in_a_table": max((r["properties"] for r in rows), default=0),
        "tables_with_drift": sum(1 for r in rows if r["drift_properties"]),
        "tables_with_soft_delete_flag": sum(1 for r in rows if r["soft_delete_candidates"]),
        "max_hot_partition_share": max((r["hot_partition_share"] for r in rows), default=0),
        "changed_7d": sum(r["changed_7d"] for r in rows),
        "changed_30d": sum(r["changed_30d"] for r in rows),
    }
    if metrics:
        out.update({
            "azure_table_capacity_mb": round((metrics.get("TableCapacity") or 0) / 1e6, 3),
            # >1 means the scan saw less than Azure reports (scan capped or sample
            # smaller than average); the calculator then scales up by this ratio.
            "capacity_vs_estimate_ratio": round(
                (metrics.get("TableCapacity") or 0) / 1e6 / max(sum(r["est_azure_mb"] for r in rows), 1e-9), 3
            ),
            "azure_table_entity_count": metrics.get("TableEntityCount"),
            "avg_read_ops_per_sec": metrics["avg_read_ops_per_sec"],
            "avg_write_ops_per_sec": metrics["avg_write_ops_per_sec"],
            "peak5m_read_ops_per_sec": metrics["peak5m_read_ops_per_sec"],
            "peak5m_write_ops_per_sec": metrics["peak5m_write_ops_per_sec"],
            "batch_transactions": metrics["batch_transactions"],
            "metrics_window_days": metrics["window_days"],
            "storage_sku": metrics.get("storage_sku", ""),
            "table_encryption": metrics.get("table_encryption", "Service"),
            "region": metrics.get("region", ""),
            "monthly_read_tx": metrics.get("monthly_read_tx", 0),
            "monthly_write_tx": metrics.get("monthly_write_tx", 0),
            "monthly_batch_tx": metrics.get("monthly_batch_tx", 0),
            "monthly_other_tx": metrics.get("monthly_other_tx", 0),
        })
    return out


def write_outputs(out_dir, rows, acct, profile):
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "profile.json").write_text(json.dumps(profile, indent=2, default=str))
    with open(out_dir / "tables.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=TABLE_COLUMNS)
        w.writeheader()
        w.writerows(rows)
    with open(out_dir / "account_inputs.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["metric", "value"])
        w.writerows(acct.items())
    lines = [
        f"# Azure Tables profile — {profile['account']}",
        "",
        (
            f"Run {profile['run_at']} · profiler {VERSION} · auth {profile['auth']} · "
            f"{profile['requests']} requests · {profile['seconds']} s"
        ),
        "",
        "| Metric | Value |",
        "|---|---|",
        *[f"| {k} | {v} |" for k, v in acct.items()],
        "",
        "| Table | Entities | Partitions | Avg B | Props | Drift | Sparsity | Changed 7d |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
        *[
            f"| {r['table']} | {r['entities']}{'' if r['scan_complete'] else '+'} | {r['partitions']} | "
            f"{r['avg_entity_bytes']} | {r['properties']} | {r['drift_properties']} | {r['sparsity']} | "
            f"{r['changed_7d']} |"
            for r in rows
        ],
        "",
        "`+` = key scan stopped at --max-scan (count is a lower bound).",
    ]
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n")


PACKAGE_FILES = ("tables.csv", "account_inputs.csv", "summary.md", "profile.json")
CONTENTS_NOTE = (
    "Counts, sizes, data-type statistics and table/property names (hashed if --redact-names). "
    "No data values, no partition or row keys, no credentials."
)


def write_package(out_dir, profile):
    """Zip the files the Lakebase calculator needs, plus a manifest with checksums."""
    stamp = profile["run_at"][:19].replace(":", "").replace("-", "")
    zip_path = out_dir.parent / f"{out_dir.name}_{profile['account']}_{stamp}.zip"
    manifest = {
        "package": "azure-tables-lakebase-profile",
        "profiler_version": VERSION,
        "account": profile["account"],
        "run_at": profile["run_at"],
        "settings": profile["settings"],
        "azure_monitor": profile["azure_monitor"] is not None,
        "contents": CONTENTS_NOTE,
        "files": {
            name: hashlib.sha256((out_dir / name).read_bytes()).hexdigest() for name in PACKAGE_FILES
        },
    }
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for name in PACKAGE_FILES:
            z.write(out_dir / name, name)
        z.writestr("MANIFEST.json", json.dumps(manifest, indent=2))
    return zip_path


def profile_all(client, names, args, now, red):
    rows, details, schemas = [], {}, {}
    for i, t in enumerate(names, 1):
        print(f"[{i}/{len(names)}] {t} ...", file=sys.stderr, flush=True)
        row, detail, props = profile_table(client, t, args, now)
        name = red(t)
        row["table"] = name
        rows.append(row)
        details[name] = detail
        schemas[name] = [red(pn) for pn in props]
        if args.redact_names:
            detail["drift"] = {red(k): v for k, v in detail["drift"].items()}
            detail["soft_delete_names"] = [red(n) for n in detail["soft_delete_names"]]
    return rows, details, schemas


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--account", help="storage account name")
    p.add_argument("--endpoint", help="Table endpoint override (sovereign cloud, private endpoint)")
    p.add_argument("--auth", choices=["auto", "sas", "key", *ENTRA_MODES], default="auto",
                   help="auto = SAS, account key, connection string, then service principal from env")
    p.add_argument("--metrics-auth", choices=ENTRA_MODES,
                   help="Entra credential for Azure Monitor (default: same as --auth if Entra, else az)")
    p.add_argument("--tables", help="comma-separated subset (default: all tables)")
    p.add_argument("--sample", type=int, default=5000, help="entities sampled per table for size/schema")
    p.add_argument("--max-scan", type=int, default=2_000_000,
                   help="max entities key-scanned per table (0 = sample only)")
    p.add_argument("--subscription", help="subscription id (enables Azure Monitor metrics)")
    p.add_argument("--resource-group", help="resource group (enables Azure Monitor metrics)")
    p.add_argument("--days", type=int, default=7, help="Azure Monitor window in days")
    p.add_argument("--no-metrics", action="store_true")
    p.add_argument("--redact-names", action="store_true", help="hash table and property names")
    p.add_argument("--out", default="./azure_tables_profile")
    p.add_argument("--no-zip", action="store_true", help="do not build the package zip for the calculator")
    args = p.parse_args(argv)

    creds, auth = credentials(args)
    if not args.account:
        sys.exit("--account is required")
    client = TableClient(args.account, args.endpoint, **creds)
    now = datetime.now(timezone.utc)
    t0 = time.time()
    names = [t.strip() for t in args.tables.split(",")] if args.tables else sorted(client.list_tables())
    red = redactor(args.redact_names)

    try:
        rows, details, schemas = profile_all(client, names, args, now, red)
    except RuntimeError as exc:
        msg = str(exc)
        hint = ""
        if "AuthorizationPermissionMismatch" in msg or "AuthorizationFailure" in msg:
            hint = ("\nThe identity can sign in but lacks data access: assign the 'Storage Table Data Reader' "
                    "role on the storage account (can take a few minutes), or use a SAS token.")
        elif "AuthenticationFailed" in msg:
            hint = "\nCredential rejected: check the SAS token / account key and its expiry, or the clock of this machine."
        elif "request failed" in msg:
            hint = "\nCannot reach the Table endpoint: check firewall / private endpoint / DNS from this machine."
        sys.exit(f"ERROR: {msg}{hint}")

    metrics, metrics_error = None, None
    if not args.no_metrics and args.subscription and args.resource_group:
        # Metrics need an Entra token for Resource Manager: reuse the data-plane Entra credential,
        # else --metrics-auth (default: Azure CLI if installed).
        m_mode = args.metrics_auth or (creds["entra"].mode if "entra" in creds else "az")
        if m_mode == "az" and not shutil.which("az"):
            metrics_error = "Azure CLI not found: pass --metrics-auth sp | mi | default, or --no-metrics"
        else:
            m_cred = creds["entra"] if "entra" in creds and creds["entra"].mode == m_mode else EntraCredential(m_mode)
            rid = (f"/subscriptions/{args.subscription}/resourceGroups/{args.resource_group}"
                   f"/providers/Microsoft.Storage/storageAccounts/{args.account}")
            try:
                metrics = monitor_metrics(m_cred, rid, args.days)
            except (RuntimeError, KeyError, IndexError, subprocess.SubprocessError) as exc:
                # Keep the reason, drop identifiers (az errors echo the resource id).
                metrics_error = (
                    str(exc)
                    .replace(args.subscription, "<subscription>")
                    .replace(args.resource_group, "<resource-group>")
                    .replace(args.account, "<account>")
                )

    acct = account_inputs(rows, metrics)
    profile = {
        "profiler_version": VERSION,
        "run_at": now.isoformat(),
        "account": red(args.account) if args.redact_names else args.account,
        "auth": auth,
        "settings": {"sample": args.sample, "max_scan": args.max_scan, "days": args.days},
        "requests": client.requests_made,
        "seconds": round(time.time() - t0, 1),
        "account_inputs": acct,
        "tables": rows,
        "table_details": details,
        "schemas": schemas,
        "azure_monitor": metrics,
        "azure_monitor_error": metrics_error,
    }
    out_dir = Path(args.out)
    write_outputs(out_dir, rows, acct, profile)
    print((out_dir / "summary.md").read_text())
    if metrics_error:
        print(f"WARNING: Azure Monitor metrics skipped: {metrics_error}", file=sys.stderr)
    print(f"Outputs in {out_dir.resolve()}", file=sys.stderr)
    if not args.no_zip:
        zip_path = write_package(out_dir, profile)
        print(f"\nSend this file to Databricks: {zip_path.resolve()}", file=sys.stderr)
        print(f"It contains: {CONTENTS_NOTE}", file=sys.stderr)


if __name__ == "__main__":
    main()
