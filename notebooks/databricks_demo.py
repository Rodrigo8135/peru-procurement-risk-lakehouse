# Databricks notebook source
# MAGIC %md
# MAGIC # Peru Procurement Risk: point-in-time join
# MAGIC
# MAGIC **Question:** which companies had a tax warning sign *on the day* they won a public award?
# MAGIC
# MAGIC This demo uses a small subset of the full pipeline, which runs locally with PySpark and Delta Lake:
# MAGIC
# MAGIC - `demo_awards`: awards to companies
# MAGIC - `demo_supplier_history`: every version of those companies in the SUNAT registry (SCD type 2)
# MAGIC
# MAGIC A warning sign is a reason to look closer, not evidence of wrongdoing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Join each award with the version that was valid on the award date
# MAGIC `valid_from` is inclusive and `valid_to` is exclusive, so each date matches one version only.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.default.demo_award_risk AS
# MAGIC WITH versions AS (
# MAGIC   SELECT
# MAGIC     *,
# MAGIC     CASE
# MAGIC       WHEN estado <> 'ACTIVO' THEN 'inactive_ruc'
# MAGIC       WHEN condicion_domicilio = 'NO HABIDO' THEN 'no_habido'
# MAGIC       WHEN condicion_domicilio LIKE 'NO HALLADO%' THEN 'no_hallado'
# MAGIC     END AS risk_reason
# MAGIC   FROM workspace.default.demo_supplier_history
# MAGIC )
# MAGIC SELECT
# MAGIC   a.award_id,
# MAGIC   a.award_date,
# MAGIC   a.amount,
# MAGIC   a.currency,
# MAGIC   then_v.estado AS estado_at_award,
# MAGIC   then_v.condicion_domicilio AS condicion_at_award,
# MAGIC   then_v.risk_reason,
# MAGIC   CASE WHEN then_v.ruc IS NOT NULL THEN then_v.risk_reason IS NOT NULL END AS risk_at_award,
# MAGIC   CASE WHEN now_v.ruc IS NOT NULL THEN now_v.risk_reason IS NOT NULL END AS risk_today
# MAGIC FROM workspace.default.demo_awards AS a
# MAGIC LEFT JOIN versions AS then_v
# MAGIC   ON a.ruc = then_v.ruc
# MAGIC   AND then_v.valid_from <= a.award_date
# MAGIC   AND (then_v.valid_to IS NULL OR a.award_date < then_v.valid_to)
# MAGIC LEFT JOIN versions AS now_v
# MAGIC   ON a.ruc = now_v.ruc
# MAGIC   AND now_v.valid_to IS NULL

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Check the join before trusting it
# MAGIC No award can be lost or duplicated, and every company must have a known status.

# COMMAND ----------

awards = spark.table("workspace.default.demo_awards")
result = spark.table("workspace.default.demo_award_risk")

assert result.count() == awards.count(), "the join lost or duplicated awards"
assert result.select("award_id").distinct().count() == result.count(), "repeated award ids"
assert result.filter("risk_at_award IS NULL").count() == 0, "awards without a known status"
print(f"OK: {result.count()} awards, one row each, all with a known status")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Results by currency
# MAGIC Currencies are never added together.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   currency,
# MAGIC   COUNT(*) AS awards,
# MAGIC   SUM(amount) AS total_amount,
# MAGIC   COUNT_IF(risk_at_award) AS awards_with_warning,
# MAGIC   SUM(CASE WHEN risk_at_award THEN amount ELSE 0 END) AS amount_with_warning
# MAGIC FROM workspace.default.demo_award_risk
# MAGIC GROUP BY currency
# MAGIC ORDER BY awards DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Why the history matters
# MAGIC The same awards, judged with the status **on the award date** and with **today's** registry
# MAGIC (the snapshot of 26 December 2026, the last one in this subset).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN risk_at_award AND risk_today THEN '1. Found by both'
# MAGIC     WHEN risk_at_award THEN '2. Missed by the current registry'
# MAGIC     WHEN risk_today THEN '3. Flagged only by the current registry'
# MAGIC     ELSE '4. Clean in both'
# MAGIC   END AS comparison,
# MAGIC   COUNT(*) AS awards
# MAGIC FROM workspace.default.demo_award_risk
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1
