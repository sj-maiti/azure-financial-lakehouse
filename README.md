# Enterprise Financial Analytics Lakehouse

Azure Databricks lakehouse for customer and transaction analytics. The pipeline maintains customer history, processes transaction corrections, isolates invalid records and reconciles daily branch totals against source-system controls.

## Architecture

```mermaid
flowchart LR
    SQL[Azure SQL] --> ADF[ADF incremental copy]
    ADF --> ADLS[ADLS Gen2 landing]
    Files[JSON files] --> ADLS
    ADLS --> Bronze[Auto Loader / Bronze]
    Bronze --> Silver[Validated events]
    Bronze --> Q[Quarantine]
    Silver --> Hist[Customer SCD2]
    Silver --> Facts[Transaction facts]
    Facts --> Gold[Daily branch totals]
    Controls[Control totals] --> Recon[Reconciliation]
    Gold --> Recon
    Gold --> BI[Databricks SQL]
```

ADF handles source extraction. Lakeflow pipelines handle transformations and file-processing state. Unity Catalog manages access to the lakehouse. The bundle configuration separates development and production targets.

## Local setup

Requires Python 3.10 or later. No additional Python packages are needed for the local reference model.

```bash
python src/demo.py
python -m unittest discover -s tests -v
```

The demo reads the JSON files in `sample_data/` and writes `out/demo.json`. All data is synthetic. To use a different input directory:

```bash
python src/demo.py --input sample_data --output out/demo.json
```

## Sample results

| Metric | Result |
|---|---:|
| Customer events | 6 |
| Transaction events | 7 |
| Customer history versions | 4 |
| Latest transaction facts | 4 |
| Quarantined records | 2 |
| Reconciled branch/date groups | 3/3 |
| Total accepted transaction amount | INR 450.00 |
| Local regression tests | 8 passed |

See [sample output](examples/demo_output.json) and [console output](examples/local_run.txt).

## Processing logic

- **Incremental extraction:** ADF copies rows in a bounded ingestion-ID window and advances its watermark after a successful copy. Auto Loader maintains separate file-processing state.
- **Customer history:** SCD Type 2 uses a per-customer sequence to order changes, including late-arriving versions. The current version has an open end.
- **Transaction facts:** The latest valid version of each transaction is retained. Duplicate deliveries do not increase financial totals.
- **Data quality:** Invalid records are excluded from Silver and retained in quarantine. Source keys and sequences must identify immutable event payloads.
- **Reconciliation:** Gold totals are compared with independent controls by date, branch and currency using a full outer join. Missing groups and amount or count mismatches are flagged.

Amounts use decimal precision and timestamps are UTC. The current source contract supports inserts and updates, not deletes. Conflicting versions are rejected by the local model; the Lakeflow implementation assumes the upstream version contract is enforced.

## Repository layout

```text
adf/                        ADF resource templates and template builder
src/demo.py                 Local reference model
src/financial_pipeline.py   Lakeflow / PySpark pipeline
sample_data/                Customer, transaction and control records
sql/                        Source schema, second batch and analytics queries
resources/                  Bundle pipeline and job definitions
examples/                   Local run output
tests/                      Regression tests
docs/                       Azure deployment runbook
databricks.yml              Bundle targets
azure-pipelines.yml         Azure DevOps pipeline
.github/workflows/          Local test workflow
```

## Azure deployment

See [deployment runbook](docs/AZURE_DEPLOYMENT.md) for workspace setup, managed identity, ADLS Gen2, ADF deployment and bundle commands. The file-based path can be used to test the Lakeflow pipeline without provisioning ADF or Azure SQL first.

## Validation status

The local model and regression tests have been executed. Azure SQL, ADF, Lakeflow, bundle deployment and cloud CI/CD are provided as deployment code and configuration; live Azure execution is pending. Local test results do not establish Spark or cloud execution results.

Next steps: live Azure validation, REST API ingestion, extended dimensional models and operational monitoring.

## References

- [Lakeflow Python development](https://learn.microsoft.com/en-us/azure/databricks/ldp/developer/python-dev)
- [Lakeflow AUTO CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc)
- [Databricks bundles](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/)
- [ADF incremental copy](https://learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-portal)
