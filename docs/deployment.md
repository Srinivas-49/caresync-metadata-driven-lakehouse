# Deployment and CI/CD

## Environments

| | dev | prod |
|---|---|---|
| Unity Catalog | `adb_caresync_dev` | `adb_caresync` |
| ADF | Git-connected authoring factory | deployed from ARM template by CD |
| Bundle | `databricks bundle deploy -t dev` (per-user dev mode) | `-t prod`, runs as service principal |
| Trigger | manual | `TGR_CARESYNC_DAILY` 05:00 UK time (started by CD) |
| Approval | none | GitHub Environment `prod` requires a reviewer |

## Pipelines

**ci.yml** (every PR and push to main; no Azure access needed)
1. `ruff`, plus a check that `sql/control/04_seed_metadata.sql` matches `metadata/`
2. unit tests: framework, DQ engine, loaders, metadata validation, governance SQL, ADF static validation
3. integration test: PostgreSQL service container + Spark + Delta, 7 pipeline runs
4. Microsoft `@microsoft/azure-data-factory-utilities` validate, plus ARM export as an artifact
5. `databricks bundle validate` (when the dev environment is configured)

**cd.yml** (`main` → dev, tag `v*.*.*` → prod)
1. **control-db**: `01`–`04` SQL scripts via `sqlcmd` with an Entra ID access token
2. **databricks**: `bundle deploy`, then run `caresync_platform_setup` (catalog, schemas, volume, masks, grants, calendar)
3. **adf** (prod only): ARM export → stop triggers → `arm-deploy` with prod parameters → start triggers and clean up removed resources (Microsoft's `PrePostDeploymentScript.Ver2.ps1`)

Authentication is **GitHub OIDC → Entra ID federated credential**. No secrets are stored in GitHub.

## One-time Azure setup

1. **Managed identity grants for the ADF system identity**
   - Azure SQL: `CREATE USER [adfcaresync00] FROM EXTERNAL PROVIDER; ALTER ROLE db_datareader ADD MEMBER [adfcaresync00]; ALTER ROLE db_datawriter ADD MEMBER [adfcaresync00]; GRANT EXECUTE ON SCHEMA::ctrl TO [adfcaresync00];`
   - Storage account: *Storage Blob Data Contributor*
   - Key Vault: *Key Vault Secrets User*
   - Databricks workspace: *Contributor* on the workspace resource, plus added as a workspace user/SP with access to the cluster policy
2. **Key Vault secrets**: `postgres-password`, `logic-app-run-report-url`
3. **Databricks**: a Unity Catalog external location for the `landing` container, plus a
   cluster policy fixing `spark_version`, `data_security_mode = SINGLE_USER` and node types.
   Put its ID in `ls_databricks.policyId`.
4. **Replace the placeholders** in `adf/linkedService/ls_databricks.json` (`<subscription-id>`, etc.)
   and the `databricks_notebook_root` global parameter (printed by `databricks bundle summary`).
5. **GitHub Environments `dev` and `prod`**, with variables: `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
   `AZURE_SUBSCRIPTION_ID`, `SQL_SERVER`, `SQL_DATABASE`, `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`,
   `DATABRICKS_WAREHOUSE_ID`, `ADF_RESOURCE_GROUP`, `ADF_FACTORY_NAME`, `ADF_DEV_RESOURCE_GROUP`,
   `ADF_DEV_FACTORY_NAME`, `UC_CATALOG`, `DATABRICKS_NOTEBOOK_ROOT`, `ALERT_EMAILS`, `KEY_VAULT_URL`.

> The ARM parameter names used in `cd.yml` (for example `default_properties_env_value`) follow the
> ADF utilities naming for global parameters. Confirm them against
> `ARMTemplateParametersForFactory.json` from the first CI artifact.

## Local development

```bash
make install      # Python 3.11+, Java 17+
make test         # everything CI runs except the Microsoft ADF validator
make e2e          # print the 7-run scenario reports
```
