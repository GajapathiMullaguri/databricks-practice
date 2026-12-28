# Learning guide

Run the job twice first, so there is history to look at. Replace `<p>` with your schema prefix
(`dev_<you>_` in dev, empty in prod).

## Features, where they are, what to try

| Feature | Where | Try |
| --- | --- | --- |
| Unity Catalog schemas and volumes | `resources/storage.yml` | Browse the landing files in Catalog Explorer |
| Auto Loader, schema evolution | `pipeline/bronze.py` | Add a `channel` field to generated orders |
| Streaming tables and materialized views | `pipeline/` | Compare how each refreshes in the pipeline graph |
| Expectations: warn, drop, fail | `retail/quality.py` | Add a rule, then read its pass and fail counts |
| Quarantine | `pipeline/silver.py` | Query `failed_rules` |
| AUTO CDC, SCD type 1 and 2 | `pipeline/silver.py` | Find a customer with more than one version |
| Liquid clustering | `cluster_by`, `cluster_by_auto` | `DESCRIBE DETAIL` a table |
| Task values and condition task | `resources/retail_job.yml` | Set `max_quarantine_rate` to `"0.01"` and watch it fail |
| For each task | `validate_gold` | Add a table to `inputs` |
| Retries, timeouts, health rules, emails | `resources/retail_job.yml` | Repair a failed run from the UI |
| Targets and variables | `databricks.yml` | `databricks bundle validate -o json` |
| AI/BI dashboard | `resources/dashboard.yml` | Open "Retail sales" and add a widget |
| CI/CD | `.github/workflows/` | Open a pull request with a failing test |

## Queries for the SQL editor

```sql
-- SCD2: customers with history
SELECT customer_id, city, segment, __START_AT, __END_AT
FROM workspace.<p>retail_silver.customers_history
WHERE customer_id IN (SELECT customer_id FROM workspace.<p>retail_silver.customers_history
                      GROUP BY customer_id HAVING count(*) > 1)
ORDER BY customer_id, __START_AT;

-- Why were rows rejected?
SELECT failed_rules, count(*) FROM workspace.<p>retail_silver.orders_quarantine GROUP BY ALL;

-- Expectation metrics from the pipeline event log
SELECT timestamp, details:flow_progress.data_quality.expectations
FROM event_log(TABLE(workspace.<p>retail_gold.daily_sales))
WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality IS NOT NULL
ORDER BY timestamp DESC;

-- Delta history and job audit
DESCRIBE HISTORY workspace.<p>retail_ops.run_audit;
SELECT * FROM workspace.<p>retail_ops.run_audit ORDER BY recorded_at DESC;
```

## Not built yet (good next exercises)

Done already: wheel packaging via bundle `artifacts` (see README,
"Packaging, grants, alerts"), schema grants in `resources/storage.yml`, and a
SQL alert on `run_audit` in `resources/alerts.yml`.

1. Column mask on `email` (verified manually in dev; bundles cannot manage
   masks on Lakeflow tables in this CLI version, so apply with SQL after
   deploy and check whether a pipeline update preserves it):

   ```sql
   CREATE FUNCTION <catalog>.<ops_schema>.mask_email(email STRING)
     RETURNS STRING RETURN '***';
   ALTER TABLE <catalog>.<silver_schema>.customers_history
     ALTER COLUMN email SET MASK <catalog>.<ops_schema>.mask_email;
   -- undo: ALTER TABLE ... ALTER COLUMN email DROP MASK;
   ```

2. Add a file-arrival trigger on the landing volume instead of the schedule.
3. Add a metric view and a Genie space over the gold tables.
4. Train a model on `customer_360` with MLflow.
5. Finish CI identity: service principal `retail-deployer` exists in the
   workspace. Remaining steps need an account admin: configure OIDC
   identity federation for GitHub (issuer
   `https://token.actions.githubusercontent.com`), add
   `permissions: id-token: write` to `.github/workflows/deploy.yml`, and
   replace the `DATABRICKS_TOKEN` secret auth with the federated exchange.
