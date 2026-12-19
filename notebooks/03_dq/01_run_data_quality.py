# Databricks notebook source
# Data quality checks produce durable rule results and record-level quarantine data.
# Critical failures stop trusted publication so downstream users do not consume bad facts.
# Rule definitions live in src/uber_eats_lakehouse/data_quality.py so rule logic and
# severity can be reused and tested separately from this Databricks orchestration code.

# COMMAND ----------

# `sys.path` and `Path` are used below to locate the deployed project so this notebook
# can import its shared rule registry.
import sys
from pathlib import Path
# A fresh UUID makes it possible to connect all results and quarantined rows from one run.
from uuid import uuid4

# PySpark SQL functions add run metadata and serialize complete failed rows.
from pyspark.sql import functions as F

# Widgets make the catalog and rule scope configurable from a job or notebook UI.
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
dbutils.widgets.text("dq_scope", "silver", "silver, gold, or all")

# The job normally runs silver-scope checks before gold tables are built. The scope
# widget is still available for manual investigation runs from the Databricks UI.
catalog = dbutils.widgets.get("catalog")
dq_scope = dbutils.widgets.get("dq_scope")
run_id = f"dq_{uuid4().hex}"

# Resolve the uploaded bundle project root so this notebook can import the same rule
# definitions that local unit tests exercise.
workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
# Convert the workspace notebook path into a filesystem path and walk back to the
# project root so Python can find the shared src package.
workspace_file = Path(f"/Workspace{workspace_path}")
project_root = workspace_file.parents[2]

# Add bundle and interactive-run locations to Python's import search path. Do not add a
# path twice; this keeps the interpreter's search list tidy.
for candidate in [str(project_root), str(project_root / "src"), str(Path.cwd()), str(Path.cwd() / "src")]:
    # The cwd entries are fallbacks for interactive notebook runs where Databricks may
    # place execution under a different driver working directory.
    if candidate not in sys.path:
        sys.path.append(candidate)

from uber_eats_lakehouse.data_quality import critical_rule_ids, marketplace_quality_rules

# COMMAND ----------

def table_exists(table_name: str) -> bool:
    """Return true when a table can be queried."""

    # Missing tables are reported as skipped rules instead of failing immediately. That
    # makes partial development runs easier to diagnose.
    try:
        # `limit(1).count()` is an action: it checks whether Spark can query at least
        # one row (or determine that the table is empty).
        spark.table(table_name).limit(1).count()
        return True
    except Exception:
        # Any error is treated as "unavailable", including permission or connectivity
        # errors. A skipped rule therefore does not prove that the table is absent.
        return False


def rule_in_scope(rule: dict[str, str]) -> bool:
    """Keep rules relevant to the requested execution scope."""

    # Scope filtering keeps the same rule registry usable for both normal pipeline
    # gates and targeted troubleshooting runs.
    source_table = rule["source_table"]
    # "all" includes every rule, regardless of its source schema.
    if dq_scope == "all":
        return True
    # Match the schema component of a fully qualified table name.
    if dq_scope == "silver":
        return ".silver." in source_table
    if dq_scope == "gold":
        return ".gold." in source_table
    # An unrecognized scope currently falls back to all rules.
    return True

# COMMAND ----------

# Build the configured rule list for this catalog, then apply the requested scope.
# The critical ID set is the actual run-stopping gate; severity is also recorded for
# reporting but does not by itself decide whether to raise at the end.
rules = [rule for rule in marketplace_quality_rules(catalog) if rule_in_scope(rule)]
critical_rules = critical_rule_ids()
# The current registry defines silver rules only. Selecting `gold` therefore produces
# no rule rows; the createDataFrame(results) call below cannot infer a schema from an
# empty list, so a gold-only run is not supported until rules or an explicit schema exist.
# `results` is an in-memory list of one summary row per evaluated or skipped rule.
results = []
# Save the IDs of critical rules that found at least one failing record.
critical_failures = []

for rule in rules:
    # Each rule owns the SQL that returns failed records. A zero-row result means the
    # rule passed and no quarantine payload is written.
    if not table_exists(rule["source_table"]):
        results.append(
            {
                "run_id": run_id,
                "rule_id": rule["rule_id"],
                "source_table": rule["source_table"],
                "severity": rule["severity"],
                "description": rule["description"],
                # -1 is a sentinel meaning the rule was not evaluated; it is not a
                # measured count of failing rows.
                "failed_record_count": -1,
                "status": "skipped_missing_table",
            }
        )
        continue

    failed_df = spark.sql(rule["failed_records_sql"])
    # count() executes the query and counts the rows returned by the rule's failure SQL.
    # Zero rows means no records violated this rule.
    failed_count = failed_df.count()
    status = "passed" if failed_count == 0 else "failed"

    results.append(
        {
            "run_id": run_id,
            "rule_id": rule["rule_id"],
            "source_table": rule["source_table"],
            "severity": rule["severity"],
            "description": rule["description"],
            "failed_record_count": failed_count,
            "status": status,
        }
    )

    if failed_count > 0:
        # Quarantine rows are normalized into a common table. The complete failed row
        # is stored as JSON so Genie or SQL users can inspect root causes later.
        # F.lit adds the same rule/run metadata to every failed row. F.struct groups
        # the original columns, and F.to_json turns that struct into one string field.
        quarantined_df = (
            failed_df.withColumn("run_id", F.lit(run_id))
            .withColumn("rule_id", F.lit(rule["rule_id"]))
            .withColumn("source_table", F.lit(rule["source_table"]))
            .withColumn("severity", F.lit(rule["severity"]))
            .withColumn("failed_at", F.current_timestamp())
            .withColumn("source_record_json", F.to_json(F.struct(*[F.col(column) for column in failed_df.columns])))
            .select("run_id", "rule_id", "source_table", "severity", "failed_at", "source_record_json")
        )
        # Append rather than overwrite so records from earlier DQ runs remain available.
        quarantined_df.write.mode("append").saveAsTable(f"{catalog}.dq.dq_failed_records")

    if failed_count > 0 and rule["rule_id"] in critical_rules:
        # Critical failures block the workflow before gold publication. Warning rules
        # remain visible in DQ results but do not stop processing.
        critical_failures.append(rule["rule_id"])

# COMMAND ----------

results_df = (
    # Turn the Python list into a Spark DataFrame, add the check timestamp, and keep a
    # consistent column order matching the durable DQ results table.
    spark.createDataFrame(results)
    .withColumn("checked_at", F.current_timestamp())
    .select(
        "run_id",
        "rule_id",
        "source_table",
        "severity",
        "description",
        "failed_record_count",
        "status",
        "checked_at",
    )
)
# Keep a historical row for each rule/run so failures and skips can be trended later.
results_df.write.mode("append").saveAsTable(f"{catalog}.dq.dq_rule_results")

# Make one run-level summary. Counts are based on the in-memory per-rule result rows;
# skipped rules are included in total_rules but not in failed_rules.
summary_df = spark.createDataFrame(
    [
        {
            "run_id": run_id,
            "dq_scope": dq_scope,
            "total_rules": len(results),
            "failed_rules": sum(1 for item in results if item["status"] == "failed"),
            "critical_failed_rules": len(critical_failures),
            "status": "failed" if critical_failures else "passed",
        }
    ]
).withColumn("started_at", F.current_timestamp()).withColumn("finished_at", F.current_timestamp())

# The summary table gives workflow operators one row per DQ execution, while the rule
# result table gives the detailed breakdown. Both timestamps below are assigned while
# creating this summary; they are not captured around the start and end of all rule work.
summary_df.select(
    "run_id",
    "dq_scope",
    "started_at",
    "finished_at",
    "total_rules",
    "failed_rules",
    "critical_failed_rules",
    "status",
).write.mode("append").saveAsTable(f"{catalog}.dq.dq_run_summary")

# Show the detailed rule outcomes in the Databricks notebook UI.
display(results_df)

if critical_failures:
    # Raising an exception marks the Databricks task failed, which enables normal job
    # retry/re-execution behavior after the bad source batch is corrected.
    # The result, summary, and quarantine writes above happen before this intentional
    # failure, so operators can inspect the evidence even when the job task fails.
    raise Exception(f"Critical data quality rules failed: {', '.join(critical_failures)}")
