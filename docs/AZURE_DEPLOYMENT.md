# Azure deployment runbook

## Prerequisites and cost control

Use a development subscription/resource group, Azure SQL Database, Azure Data Factory, ADLS Gen2 (hierarchical namespace), and a Unity Catalog-enabled Azure Databricks workspace with serverless Lakeflow pipelines available. Set budget alerts first. Use development resources for the initial deployment. Clean up disposable resources after testing; stopping compute does not remove storage/database charges.

## 1. Storage and identity

- Create a private landing container, with `customers`, `transactions`, and `controls` folders. Enable system-assigned managed identity on ADF. Grant its identity Storage Blob Data Contributor on the landing container only.
- Create a Databricks Access Connector with managed identity and grant the identity Storage Blob Data Reader on the landing container. In Unity Catalog create an Azure managed-identity storage credential and external location, then grant the pipeline execution principal the required read permissions; alternatively create an external volume rooted at the landing location and grant READ VOLUME. Give it USE CATALOG, USE SCHEMA and table creation/management rights in its dedicated target schema. Avoid workspace-wide privileges.
- Set up a separate catalog/schema or schema per dev/prod target. Do not share a checkpoint or target schema across environments. Set the landing path to `/Volumes/<catalog>/<schema>/<volume>` or an authorized `abfss://landing@<account>.dfs.core.windows.net` path.
- Use Microsoft Entra authentication for Azure SQL if possible; create a contained database user for ADF identity with SELECT on source/watermark tables and EXECUTE on the watermark procedure. Configure required private endpoints/network rules for the chosen setup. If a connector requires a SQL secret, store it in Key Vault, grant ADF secret GET access, and reference it through an ADF Key Vault linked service; no passwords in Git. Key Vault is an optional configuration for secret-based authentication.

## 2. Choose an ingestion path

**Quick Databricks-only demonstration:** upload all JSON files under `sample_data/` preserving the three subfolders to your authorized landing location. No ADF or Azure SQL is required for this path. For a two-update demonstration upload batch 01 first, run the pipeline, upload batch 02, run again. Upload the final controls before the final reconciliation run. An intermediate mismatch is expected when using final controls before the second batch.

**Full ADF demonstration:** run `sql/source_schema.sql` in a fresh Azure SQL database. In ADF Studio create and test linked services named `finance_sql_ls` (Azure SQL) and `finance_adls_ls` (ADLS Gen2), preferably using managed identity. Generate ADF templates with `python adf/build_templates.py --filesystem landing`. Deploy the dataset definitions before the individual ingestion pipelines and then the `ingest_finance` parent. The templates are Azure REST resource bodies, not a complete ARM template; use the command below (Bash/Azure Cloud Shell) after `az login` and set your values. Confirm the ADF connector and identity permissions in Studio before triggering.

```bash
SUB=$(az account show --query id -o tsv)
RG=your-resource-group
FACTORY=your-data-factory
BASE="https://management.azure.com/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.DataFactory/factories/$FACTORY"
for f in adf/generated/datasets/*.json; do
  az rest --method put --url "$BASE/datasets/$(basename "$f" .json)?api-version=2018-06-01" --body "@$f"
done
for n in ingest_customers ingest_transactions ingest_finance; do
  az rest --method put --url "$BASE/pipelines/$n?api-version=2018-06-01" --body "@adf/generated/pipelines/$n.json"
done
```

Trigger `ingest_finance` and inspect its copy activity output. Upload `sample_data/controls/expected.json` to `controls/` separately. After the first successful run execute `sql/second_batch.sql`, trigger ADF again, and confirm watermarks advanced to 6 and 7. Then trigger the Lakeflow refresh. Do not mix quick-demo files and ADF files in a single landing folder unless intentionally testing replays.

The ADF copy uses `(old_id, high_id]`, one immutable source feed per table, and deterministic output paths; it advances the watermark only after successful copy. Source ingestion IDs must be commit-ordered (the demo seeds serially); for concurrent production writers use a durable CDC/commit sequence or consistent extraction window instead. Keep only one active ingestion per feed, do not start Lakeflow while files are being copied, and use separate source and processing watermarks in a production design. If a failure occurs after copy but before watermark update, replay the same interval; a larger subsequent upper bound can produce duplicate events that the target handles under its version contract. Do not overwrite landing files after they are successfully consumed. Production hardening would use staging + atomic publication/manifest and independent audit records.

## 3. Deploy Databricks bundle

Install current Databricks CLI; set environment variables (PowerShell example):

```powershell
$env:DATABRICKS_HOST = 'https://adb-REPLACE.azuredatabricks.net'
$env:BUNDLE_VAR_workspace_host = $env:DATABRICKS_HOST
$env:BUNDLE_VAR_catalog = 'your_catalog'
$env:BUNDLE_VAR_schema = 'finance_dev'
$env:BUNDLE_VAR_landing_path = '/Volumes/your_catalog/landing/finance'
databricks auth login --host $env:DATABRICKS_HOST
# If multiple profiles exist, select the intended one with --profile.
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev refresh_financial
```

Review the resolved bundle configuration before deploying. The pipeline uses serverless compute; if unavailable, adapt the pipeline compute configuration for your workspace. The deployment assumes existing UC catalog/schema/volume. Live bundle and workspace validation is pending. Check the pipeline graph, expectations and event log; run `sql/analytics.sql` in a SQL warehouse using the target catalog/schema. Expect 4 transaction facts, 4 customer history rows, 2 quarantine records and 3 matching control groups after both batches. SCD2 validity is expressed in source sequence, not wall-clock time. Compare the results with the expected counts and investigate any differences.

## 4. Azure DevOps CI/CD

Import the repo or connect it to Azure Pipelines and choose `azure-pipelines.yml`. The default is tests only. For optional development deployment, configure an authorized Databricks service principal and OAuth M2M credentials as secret variables; set the workspace and FINANCE_* values, and enable `deployDev`. Use approvals and separate credentials, schemas and landing paths for production. Cloud CI/CD execution is pending.

## 5. Backlog

Planned extensions: REST API ingestion, loan data, expanded star schema, private networking, PII access policies, Azure Monitor dashboards and multi-environment release validation.
