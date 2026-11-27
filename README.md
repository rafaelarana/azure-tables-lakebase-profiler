# Azure Table Storage profiler

A small, read-only script that measures the size, shape and activity of the tables in an Azure
Storage account, so that a move to a relational database (for example Databricks Lakebase,
managed PostgreSQL) can be sized and costed. It produces one zip file to share with whoever runs
the sizing.

* **Read-only.** Lists tables, reads keys and timestamps, samples entities. Never writes,
  updates or deletes anything.
* **No data values leave your environment.** Only counts, sizes, data-type statistics and
  table/property names. See [What information is captured](#what-information-is-captured).
* **One file, one dependency.** Python 3.9+ and `requests`. Runs on a laptop, a VM or Azure Cloud Shell.

> Community tool, provided as-is under the MIT license. It is not an official Microsoft or
> Databricks product.

## Quick start

```bash
pip install requests        # Azure Cloud Shell already has it

# Read-only SAS, valid 1 day (Linux / Cloud Shell; on macOS use: date -u -v+1d +%Y-%m-%dT%H:%MZ)
export AZURE_STORAGE_SAS_TOKEN="$(az storage account generate-sas --account-name <account> \
  --services t --resource-types sco --permissions rl \
  --expiry $(date -u -d '+1 day' +%Y-%m-%dT%H:%MZ) -o tsv)"

python3 azure_tables_profiler.py --account <account> \
  --subscription <subscription-id> --resource-group <resource-group> --days 7

unset AZURE_STORAGE_SAS_TOKEN
```

The last lines of the output name the package, e.g.
`azure_tables_profile_<account>_<timestamp>.zip`. **Review it, then send that zip.**
Drop `--subscription/--resource-group` to skip Azure Monitor (traffic and account settings).

## Authentication

Choose with `--auth` (default `auto`). Credentials are read from environment variables or your
existing sign-in; they are never written to disk or to the output.

| `--auth` | Credential | Set |
|---|---|---|
| `auto` | First found: SAS token, account key, connection string, then a service principal | see the rows below |
| `sas` | Shared Access Signature, Table service, read + list (`ss=t`, `sp=rl`) | `AZURE_STORAGE_SAS_TOKEN` |
| `key` | Storage account key | `AZURE_STORAGE_KEY` |
| *(auto)* | Connection string (account key or SAS) | `AZURE_STORAGE_CONNECTION_STRING` |
| `az` | Microsoft Entra ID: your Azure CLI sign-in | `az login` |
| `sp` | Entra ID: service principal with a client secret | `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` (optional `AZURE_AUTHORITY_HOST` for sovereign clouds) |
| `mi` | Entra ID: managed identity (Azure VM/VMSS, App Service, Functions, Container Apps, Cloud Shell) | nothing; `AZURE_CLIENT_ID` selects a user-assigned identity |
| `default` | Entra ID: `DefaultAzureCredential` from `azure-identity` (environment, workload identity, managed identity, CLI, VS Code, …) | `pip install azure-identity` |

Permissions:

* **Data** (always): SAS with read + list, an account key, or an Entra ID identity with the
  **Storage Table Data Reader** role on the storage account.
* **Azure Monitor** (optional, with `--subscription` and `--resource-group`): an Entra ID identity
  with **Reader** on the storage account. The `--auth` identity is reused when it is Entra ID;
  otherwise the Azure CLI sign-in is used. Override with `--metrics-auth az | sp | mi | default`.

Recommended for production accounts: a short-lived SAS with read + list, or an Entra ID identity
with Storage Table Data Reader + Reader. Avoid account keys: they grant full write access.

## Options

| Option | Default | Description |
|---|---|---|
| `--account` | — | Storage account name (taken from the connection string if set). |
| `--endpoint` | `https://<account>.table.core.windows.net` | Sovereign clouds, private endpoint DNS, Azurite. |
| `--tables` | all | Comma-separated subset of tables. |
| `--sample` | 5000 | Entities sampled per table for sizes and data types. |
| `--max-scan` | 2,000,000 | Entities key-scanned per table (exact counts, partitions, change rate). `0` = sample only. |
| `--subscription`, `--resource-group` | — | Enable Azure Monitor metrics and account settings. |
| `--days` | 7 | Azure Monitor window. |
| `--redact-names` | off | Replace account, table and property names with hashes. |
| `--out` | `./azure_tables_profile` | Output folder; the zip is written next to it. |
| `--no-zip`, `--no-metrics` | off | Skip the zip / Azure Monitor. |

**Cost and load on your account:** about one read transaction per 1,000 entities scanned plus the
sample (2 million entities ≈ 2,000 transactions, a fraction of a cent at standard prices). Reads
are sequential, one request at a time, with back-off on throttling.

## What information is captured

The zip contains five files. You can open all of them before sending.

| File | Content |
|---|---|
| `summary.md` | Human-readable overview of the figures below. |
| `tables.csv` | One row per table (fields below). |
| `account_inputs.csv` | Account-level totals and Azure Monitor figures (fields below). |
| `profile.json` | All of the above plus per-table data-type detail and property-name lists. |
| `MANIFEST.json` | Profiler version, run time, settings, SHA-256 checksum of each file. |

### Per table (`tables.csv`)

| Field | Meaning | Source |
|---|---|---|
| `table` | Table name (hashed with `--redact-names`) | list tables |
| `entities`, `scan_complete` | Entity count; `False` if the key scan stopped at `--max-scan` | key scan |
| `partitions`, `max_entities_per_partition`, `hot_partition_share` | Number of distinct partition keys, size of the largest partition, its share of the table. **Partition key values are not exported** | key scan |
| `avg_entity_bytes`, `p95_entity_bytes`, `max_entity_bytes` | Entity size per Azure's billing formula | sample |
| `est_pg_row_bytes`, `est_azure_mb`, `est_pg_mb`, `est_raw_json_mb` | Estimated table size in Azure, as typed PostgreSQL rows, and as JSON | sample × count |
| `properties`, `avg_properties_per_entity`, `sparsity` | Distinct property names, average set per entity, share of empty slots | sample |
| `drift_properties`, `case_variant_properties` | Properties stored with more than one data type; names differing only by case | sample |
| `large_value_properties`, `binary_properties`, `datetime_properties` | Properties with values > 8 KB; count of Binary and DateTime properties | sample |
| `soft_delete_candidates` | Boolean properties named like `IsDeleted`, `Deleted`, `IsActive`, `Status` | sample |
| `changed_1d`, `changed_7d`, `changed_30d` | Entities whose `Timestamp` falls in the last 1/7/30 days | key scan |
| `oldest_timestamp`, `newest_timestamp` | Oldest and newest entity `Timestamp` | key scan |
| `sampled_entities` | Entities in the sample | sample |

### Account level (`account_inputs.csv`)

* Totals of the table figures (tables, entities, estimated sizes, change counts, widest table,
  tables with type drift or soft-delete flags).
* With Azure Monitor: `TableCapacity`, `TableEntityCount`; average and peak (5-minute) read and
  write operations per second; batch transactions; monthly transactions by billing class (read,
  write, batch, other); storage redundancy (e.g. `LRS`), table encryption key type
  (`Service` / `Account`) and region.

### Extra detail in `profile.json`

* Per table: count of properties per data type (`Edm.String`, `Edm.Int64`, …); for properties with
  type drift, the **property name** and how many sampled entities hold each type; names of
  soft-delete candidate properties; time taken.
* Per table: the **list of property names** (the column names a relational schema would need).
* Run settings (sample size, scan cap, days), number of requests, duration, credential *type*
  (e.g. `sas`, `entra-mi`; never the credential itself), Azure Monitor transaction counts per
  API operation name.

### Never captured

* **Property values** of any entity, and **PartitionKey / RowKey values**.
* Credentials, tokens, SAS signatures or keys.
* Subscription ID and resource group (Azure Monitor error messages are scrubbed of them).
* Anything outside the storage account you name (its tables, and with Azure Monitor its metrics and
  redundancy/encryption settings).

### `--redact-names`

Replaces the account, table and property names with the first 10 hex characters of their
SHA-256 hash, consistently across all files, so the structure can still be analysed. This is
**pseudonymisation, not anonymisation**: someone who guesses a name can confirm it by hashing it.
If names themselves are sensitive, review `tables.csv` and `profile.json` (the `schemas` and
`table_details` keys) before sending.

## Troubleshooting

| Message | Fix |
|---|---|
| `AuthorizationPermissionMismatch` | The identity signed in but lacks data access: assign **Storage Table Data Reader** (propagation takes a few minutes) or use a SAS. |
| `AuthenticationFailed` | SAS/key wrong or expired, or the machine clock is off. |
| `request failed` / timeouts | Firewall, private endpoint or DNS blocks the Table endpoint from this machine. |
| `Azure Monitor metrics skipped` | Missing Reader role, Azure CLI not installed (use `--metrics-auth`), or wrong subscription/resource group. The table profile is still produced. |

## License

MIT, see [LICENSE](LICENSE).
