# Financial Data Integration and Analytics

**Personal portfolio work sample by Dipak Thorat** | Azure Data Engineering

Every record is fictional. This is independent demonstration code, not a client repository or production system.

## Business requirement

Connect Databricks directly to read-only Teradata using JDBC and encrypted transport. ADF orchestrates; credentials come from a Key Vault-backed scope. Bronze Parquet, Silver Delta and Gold fact/dimension are built. Synapse Dedicated SQL Pool stages Parquet exports and publishes reporting tables for Power BI. The checkpoint advances after publishing.

## Architecture

~~~mermaid
flowchart LR
 A["Teradata read only"] -->|"JDBC + TLS"| D["Databricks PySpark"]
 B["ADF orchestration"] --> D
 C["Own Azure SQL checkpoint"] --> B
 D --> E["Bronze Parquet"]
 E --> F["Silver Delta MERGE"]
 F --> G["Gold fact + dimension"]
 G --> I["Parquet export"]
 I --> J["Synapse staging + warehouse"]
 J --> K["Power BI"]
 J --> C
 D --> Q["Quarantine + audit"]
~~~

| Component | Purpose |
|---|---|
| Azure Data Factory | Orchestration, dependencies and retries |
| Teradata JDBC / Key Vault | Secure source access |
| ADLS Gen2 | Raw data, quarantine and audit |
| Azure Databricks, PySpark, Spark SQL, Delta Lake | Data validation, MERGE and Gold aggregation |
| Azure SQL Database | Persistent watermark |
| Synapse Dedicated SQL Pool | Business-ready data for reporting |
| Git, GitHub, Jenkins and ARM | CI/CD |

## Run locally (no cloud account needed)

Python 3.10+ is sufficient; no pip install required. Open a terminal in the repository:

~~~bash
python src/local_etl.py --batch full
python src/local_etl.py --batch incremental
python -m unittest discover -s tests -v
~~~

Python + SQLite models the ETL workflow locally, with money stored as integer cents. The Azure notebook uses PySpark, decimal money, Parquet and Delta Lake. The local test does **not** deploy Azure or test the cloud network.

| Metric | Full | Incremental |
|---|---:|---:|
| Input rows | 6 | 5 |
| Valid before deduplication | 5 | 4 |
| Rejected | 1 | 1 |
| Duplicate records | 1 | 1 |
| Silver cumulative rows | 4 | 6 |
| Silver / Gold cumulative amount | 415.75 | 530.75 |

Inspect output/gold.csv, output/silver.csv, output/rejects.csv and output/audit.csv.
The examples folder contains output generated from the local demo. Re-running the same file skips it. Remove generated output/ to start again. Tests use temporary databases and check full/incremental load, replay, failure rollback, schema mismatch and changed file.

## Sample columns

| Column | Meaning |
|---|---|
| transaction_id | Unique business key |
| account_id | Related store, account or customer |
| transaction_type | Reporting category (Deposit, Withdrawal, Transfer) |
| business_date | Date of activity |
| amount | Non-negative synthetic money; includes intentional invalid data |
| last_modified | UTC source change timestamp |

## Azure workflow

1. Source owner creates demo_source in a Teradata sandbox and runs sql/source_full.sql. Grant SELECT only on financial_transactions. Run source_incremental.sql after the first run. Never write in the client's database.
2. Configure approved private network routes and TLS trust. Install approved Teradata JDBC driver on compute. Set approved encrypted JDBC URL and Key Vault-backed Databricks secret scope with teradata-user and teradata-password. Notebook reads credentials via dbutils.secrets.
3. Initialize separate Azure SQL control with sql/control.sql. ADF reads old checkpoint and calls notebook with JDBC settings. It queries MAX(last_modified) then reads the bounded timestamp window. ADF does not copy Teradata rows.
4. Notebook archives Bronze, validates, deduplicates via Delta MERGE and builds Gold fact, dimension and daily tables. Export fact and dim to warehouse_export/<run-id>/fact and dim in Parquet.
5. Provision Synapse Dedicated SQL Pool (not serverless). Replace YOUR_ACCOUNT and YOUR_CONTAINER in sql/synapse.sql and run against the pool. Grant Synapse workspace managed identity Storage Blob Data Reader and ADF MI permission to execute dbo.publish_finance (ensure execution context can COPY and change tables). Configure Entra admin, security and approved network. ADF invokes the procedure; COPY INTO stages both snapshots, checks counts, publishes in a transaction.
6. Commit watermark only after successful publish. Failure keeps old checkpoint, rerun; full snapshot from Silver replaces warehouse data idempotently.
7. Power BI Desktop > Get Data > Azure Synapse Analytics SQL (or SQL Server). Enter dedicated endpoint/database, authenticate via Entra, select dbo.v_daily_finance and approved fact/dimension tables. Configure service refresh with BI admin.

## Azure setup and deployment

- Provision a sandbox resource group, hierarchical namespace ADLS Gen2, Azure SQL control DB, Databricks UC-enabled workspace and compute. ARM deploys ADF and its orchestration assets, not these paid services. Stop compute when unused.
- Deploy ARM once to create the factory system-assigned managed identity. Provision identity permissions: ADF MI must be registered in Databricks, allowed workspace access and CAN ATTACH TO compute and notebook execution, with required Azure workspace IAM access. Grant ADF MI appropriate storage permissions. Validate ADF linked services in Studio.
- Configure a UC catalog/schema from parameters, Access Connector managed identity, storage credential and external location covering lake_root. Grant the job identity USE CATALOG/SCHEMA, CREATE TABLE, MODIFY and READ FILES/WRITE FILES in sandbox. Secure storage and network using approved private connectivity and ACL/RBAC. No keys in code.
- Create an Entra user for ADF MI in own Azure SQL control. Grant SELECT on control tables and EXECUTE on included procedures. Use SSMS or Azure SQL Query Editor as admin for setup. Do not grant write access on client source.
- Use Azure CLI and current Databricks CLI. Copy deployment/parameters.example.json to deployment/parameters.dev.json (ignored by Git). Replace all REPLACE values and environment settings. Use a unique factory name. Import notebooks/etl.py using workspace UI (path must match notebookPath), or use:

~~~bash
databricks workspace import-dir notebooks /Shared/teradata-azure-data-engineering --overwrite
az login
az account set --subscription YOUR_SUBSCRIPTION
az deployment group validate --resource-group YOUR_RG --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
az deployment group create --resource-group YOUR_RG --mode Incremental --template-file deployment/arm-template.json --parameters @deployment/parameters.dev.json
~~~

ADF Studio > Author > PL_Main > Debug or Add trigger > Trigger now. For scheduled deployment, create a Schedule Trigger only after verifying the manual execution. The included pipeline limits concurrency to one.

## Where we write each query

| Location | Code |
|---|---|
| Source owner's SSMS or Teradata SQL client | sql/source_full.sql and source_incremental.sql (database projects only) |
| Own Azure SQL | sql/control.sql |
| ADF Studio | ADF assets via ARM; adf/PL_Main.json is readable extract |
| Databricks | notebooks/etl.py |
| Databricks SQL | sql/quality_checks.sql and sql/analytics.sql |
| Synapse SQL editor | sql/synapse.sql (finance only) |
| Local terminal / Jenkins | src/local_etl.py, tests/test_etl.py, Jenkinsfile |
| Azure CLI / Jenkins | deployment/arm-template.json and deploy.sh |

## Error handling and optimization

| Issue | Where to check | Resolution |
|---|---|---|
| Source connection or permission | ADF Monitor, SHIR logs or JDBC exception | Check private route, valid TLS trust, read-only grants and secrets |
| Missing files or schema | ADF Copy, Databricks run output | Check input path/header, correct source issue |
| Duplicate key | Silver validation | Select newest timestamp, deterministic hash tie-break, MERGE |
| Bad amount or null | Quarantine and audit | Correct through source owner, process approved correction batch |
| Warehouse publication failed | Synapse procedure/ADF Monitor | Check permissions or schema; checkpoint unchanged, retry |
| Checkpoint conflict | SQL procedure error | Avoid overlap, investigate, retry from last successful watermark |
| Slow transformation | Spark UI, SQL history, ADF metrics | Push watermark filters, select needed columns, tune file size and partitioning |

Gold rebuild and full snapshot publication suit the tiny demo. At scale rebuild only affected partitions;
evaluate Delta OPTIMIZE/clustering and JDBC partitioning based on Spark UI and source load.
Timestamp windows assume complete source batches with increasing UTC timestamps. For late/same-timestamp
changes use an agreed overlap + MERGE, composite cursor or CDC/change tracking. Deletes need explicit
tombstones or reconciliation. Agree quarantine thresholds with the business.
Delta and Azure SQL writes are not a distributed transaction; replay with the same immutable input is
idempotent for MERGE and Gold rebuild. Avoid concurrent writers.

## CI/CD with Git, GitHub, Jenkins and ARM

1. Create a Jenkins multibranch pipeline for this repository. Agent requires Python 3, Azure CLI and current Databricks CLI.
2. PR/code review: Jenkins checks out code, runs tested local unit suite and syntax check. Merge reviewed change to main.
3. In Jenkins credentials set azure-deploy-sp (username=client ID, password=secret), azure-tenant, azure-subscription, azure-resource-group and portfolio-arm-parameters (secret file: filled parameter JSON). Service principal needs scoped ARM deployment and Databricks workspace permissions. Use workload identity federation when supported.
4. Run main branch with DEPLOY_AZURE=true only for a prepared sandbox. deployment/deploy.sh imports notebook, validates and deploys ARM in Incremental mode.
5. Test linked services, full/incremental, then verify counts. Promote the reviewed commit using separate DEV/TEST/PROD parameters and credentials with release approval. No automatic production deploy. For rollback redeploy previously approved code; assess Delta/SQL recovery and watermark separately. Never blindly reset checkpoints.

## Interview summary

Connect Databricks directly to read-only Teradata using JDBC and encrypted transport. ADF orchestrates; credentials come from a Key Vault-backed scope. Bronze Parquet, Silver Delta and Gold fact/dimension are built. Synapse Dedicated SQL Pool stages Parquet exports and publishes reporting tables for Power BI. The checkpoint advances after publishing.

## Validation status

Offline tests run against fictional data. Azure assets are reference implementations requiring a configured environment;
they have not been executed against real Azure, Teradata, SQL Server or Synapse here. Validate in a sandbox first.
