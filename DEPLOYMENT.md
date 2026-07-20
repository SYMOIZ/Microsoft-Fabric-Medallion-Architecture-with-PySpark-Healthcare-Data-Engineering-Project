# Deployment Guide

How to get this medallion pipeline running end to end — in Microsoft Fabric (the intended target), on open-source Spark, or on Databricks.

- [Option A — Microsoft Fabric (recommended)](#option-a--microsoft-fabric-recommended)
- [Option B — Run locally with open-source Spark](#option-b--run-locally-with-open-source-spark)
- [Option C — Databricks (string functions notebook)](#option-c--databricks-string-functions-notebook)
- [Orchestration and scheduling](#orchestration-and-scheduling)
- [Connecting Power BI](#connecting-power-bi)
- [CI/CD and source control](#cicd-and-source-control)
- [Troubleshooting](#troubleshooting)
- [Cost and cleanup](#cost-and-cleanup)

---

## Option A — Microsoft Fabric (recommended)

**Time:** ~25 minutes, most of it the CSV upload.

### A1. Get a Fabric workspace

1. Sign in at [app.fabric.microsoft.com](https://app.fabric.microsoft.com/).
2. Start the **60-day free trial** if you don't have capacity (account manager → *Free trial*).
3. **Workspaces → New workspace**. Name it — the notebooks assume `HealthDataProject`.
4. Under *Advanced*, confirm a **Fabric capacity** (trial or F-SKU) is assigned. Without capacity, Spark notebooks won't start.

> Using a different workspace name is fine — you'll rewire paths in step A4.

### A2. Create the schema-enabled Lakehouse

1. In the workspace: **+ New item → Lakehouse**.
2. Name it **`LH_Health`** (exact — it's hardcoded in every `saveAsTable`).
3. ✅ **Tick "Lakehouse schemas (Public Preview)"** at creation time.

> ⚠️ This is the single most common setup failure. Three-part names like `LH_Health.Bronze.bronze_health_data` **require** a schema-enabled Lakehouse, and the option **cannot be enabled after creation**. If you miss it, delete the Lakehouse and recreate it.

Create the three schemas — open the Lakehouse, then in a notebook cell:

```python
spark.sql("CREATE SCHEMA IF NOT EXISTS LH_Health.Bronze")
spark.sql("CREATE SCHEMA IF NOT EXISTS LH_Health.Silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS LH_Health.Gold")
```

### A3. Land the source data

1. Download **Hospital Inpatient Discharges (SPARCS De-Identified): 2016** from [health.data.ny.gov](https://health.data.ny.gov/) as CSV (~500 MB).
2. In the Lakehouse Explorer, right-click **Files → New subfolder → `Landing`**.
3. Right-click `Landing` → **Upload → Upload files** → select the CSV.
4. Wait for it to finish, then right-click the file → **Copy ABFS path**. Keep it on your clipboard.

> Browser upload can be flaky above ~1 GB. For larger files use [OneLake File Explorer](https://learn.microsoft.com/fabric/onelake/onelake-file-explorer) or `azcopy`.

### A4. Import and rewire the notebooks

1. **Workspace → Import → Notebook → From this computer**, and upload all three `.ipynb` files.
2. Open `BronzeLayerDemo` → **Explorer → Add data source → Existing Lakehouse → `LH_Health`**. Repeat for the other two. A notebook without an attached Lakehouse cannot resolve `saveAsTable` targets.
3. Update the paths to match **your** workspace:

`BronzeLayerDemo.ipynb`, cell 2 — paste your copied ABFS path:

```python
fl_path = 'abfss://<YOUR_WORKSPACE>@onelake.dfs.fabric.microsoft.com/LH_Health.Lakehouse/Files/Landing/<YOUR_FILE>.csv'
```

`SilverLayerDemo.ipynb`, cell 1 — either update the workspace name, or better, drop the path entirely:

```python
# Portable — no hardcoded workspace
bronze_df = spark.read.table('LH_Health.Bronze.bronze_health_data')
```

### A5. Run the pipeline

Run the notebooks **in order**, top to bottom:

| Order | Notebook | Typical runtime | Verify |
|---|---|---|---|
| 1 | `BronzeLayerDemo` | 2–4 min | Final cell prints ~2.5M rows |
| 2 | `SilverLayerDemo` | 3–5 min | `Total_Charges` shows as `double` in the schema |
| 3 | `goldlayer` | 3–6 min | Three tables under the `Gold` schema |

First run includes ~2 minutes of Spark session startup. Subsequent runs reuse the warm session.

**Before the first run**, apply these two fixes so the notebooks are re-runnable — see [README → Known gotchas](README.md#known-gotchas-and-how-to-fix-them):

```python
# SilverLayerDemo, final cell
trans_df.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Silver.silver_health_data')

# goldlayer — every write cell
.write.mode('overwrite').format('delta').saveAsTable(...)
```

Without `mode('overwrite')`, the first run succeeds and every re-run fails with `TableAlreadyExistsException`.

### A6. Verify the deployment

```python
# All tables present?
display(spark.sql("SHOW TABLES IN LH_Health.Gold"))

# Row counts line up across layers?
for t in ['Bronze.bronze_health_data','Silver.silver_health_data','Gold.Fact_Discharge_Enriched']:
    print(t, spark.table(f'LH_Health.{t}').count())

# Types actually cast?
spark.table('LH_Health.Silver.silver_health_data').select(
    'Total_Charges','Total_Costs','Length_of_Stay','Cost_Per_Day'
).printSchema()

# Sanity-check the business logic
display(spark.sql("""
    SELECT Hospital_Name FROM LH_Health.Gold.dim_hospital LIMIT 10
"""))
display(spark.sql("""
    SELECT High_Cost_Flag, COUNT(*) AS n, ROUND(AVG(Profit_Margin),2) AS avg_margin
    FROM LH_Health.Gold.Fact_Discharge_Enriched GROUP BY High_Cost_Flag
"""))
```

Bronze, Silver, and the enriched fact should all have the **same row count** — none of these layers filter rows. A mismatch means something was dropped unintentionally.

---

## Option B — Run locally with open-source Spark

No Fabric account needed. Good for learning the PySpark itself.

```bash
pip install pyspark==3.5.1 delta-spark==3.2.0 jupyterlab
jupyter lab
```

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("MedallionLocal")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
    .getOrCreate())

spark.sql("CREATE DATABASE IF NOT EXISTS Bronze")
spark.sql("CREATE DATABASE IF NOT EXISTS Silver")
spark.sql("CREATE DATABASE IF NOT EXISTS Gold")
```

Three changes to the notebook code:

| Fabric | Local |
|---|---|
| `abfss://...` | `./data/Landing/sparcs_2016.csv` |
| `LH_Health.Bronze.table_name` | `Bronze.table_name` (two-part — local Hive metastore has no catalog tier) |
| `display(df)` | `df.show(20, truncate=False)` |

Give the JVM room for a 500 MB CSV — `.config("spark.driver.memory", "8g")` — or test on a subset first (`head -100000`).

---

## Option C — Databricks (string functions notebook)

`String Function.ipynb` targets Databricks Unity Catalog, not Fabric.

1. Import into your Databricks workspace (**Workspace → Import → File**).
2. Attach to any running cluster (DBR 13.3 LTS+; Community Edition is fine).
3. Provide the data. Either upload `GlobalSuperstore.csv` to a UC Volume matching the notebook's path:
   ```
   /Volumes/ytdemo/data/demodata/GlobalSuperstore.csv/
   ```
   …or point the read at your own location:
   ```python
   df = spark.read.csv('/Volumes/<catalog>/<schema>/<volume>/GlobalSuperstore.csv',
                       header=True, inferSchema=True)
   ```
4. Run all cells. Cells 17–21 are empty scratch cells — safe to delete.

To run it in **Fabric** instead, swap the volume path for an `abfss://` path; the rest of the code is portable.

---

## Orchestration and scheduling

### Simple: schedule the notebooks

Each notebook → **Settings (⚙) → Schedule → On**. Stagger start times so Bronze finishes before Silver starts.

Fragile, though — a slow Bronze run means Silver reads stale data. Use a pipeline instead.

### Recommended: a Fabric Data Pipeline

1. **+ New item → Data pipeline**, name it `PL_Health_Medallion`.
2. Drag three **Notebook** activities onto the canvas; bind them to Bronze, Silver, Gold.
3. Connect them with **On success** (green) arrows: Bronze → Silver → Gold. This guarantees ordering and stops the chain on failure.
4. **Schedule** on the pipeline (e.g. daily 02:00 UTC).
5. Add an **Office 365 Outlook** activity on the **On failure** path for alerting.

```
[Notebook: Bronze] --success--> [Notebook: Silver] --success--> [Notebook: Gold]
        |                              |                              |
        └──────────── failure ─────────┴──────────────────────────────┘
                                       ▼
                            [Send failure email]
```

### Making re-runs safe

Scheduled runs need idempotency. The current code fully overwrites each layer every run — correct, but wasteful at scale. For incremental loads, switch Silver to a merge:

```python
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, 'LH_Health.Silver.silver_health_data')
(target.alias('t')
    .merge(trans_df.alias('s'), 't.Discharge_Key = s.Discharge_Key')
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())
```

This needs a stable business key — SPARCS has no natural one, so derive a surrogate key from the columns that uniquely identify a discharge.

---

## Connecting Power BI

Fabric Lakehouse tables are query-ready with no import step.

1. Open `LH_Health` → top-right selector → **SQL analytics endpoint**.
2. **New semantic model**, and select the three Gold tables.
3. Model relationships: `Fact_Discharge_Enriched[Facility_Name]` → `dim_hospital[Hospital_Name]` (many-to-one, single direction).
4. **New report** and build against the semantic model.

This uses **Direct Lake** — Power BI reads Delta files in OneLake directly, so there's no refresh schedule and no data duplication. Report data is current as soon as the Gold notebook finishes.

Starter measures:

```dax
Avg Cost Per Stay = AVERAGE(gold_hospital_summary[Avg_Cost_Per_Stay])
Total Profit Margin = SUM(Fact_Discharge_Enriched[Profit_Margin])
High Cost Discharge % =
DIVIDE(
    CALCULATE(COUNTROWS(Fact_Discharge_Enriched), Fact_Discharge_Enriched[High_Cost_Flag] = "Y"),
    COUNTROWS(Fact_Discharge_Enriched)
)
```

---

## CI/CD and source control

Connect the workspace to this repo so notebook changes are versioned:

1. **Workspace → Workspace settings → Git integration**.
2. Authenticate to **GitHub** (or Azure DevOps), pick this repository and a branch.
3. **Connect and sync**. Fabric writes notebooks as `.py` under `<notebook>.Notebook/notebook-content.py` — not `.ipynb`. Expect both formats in the repo after the first sync.
4. Thereafter: **Source control** shows incoming/outgoing changes; commit from the Fabric UI, or push from Git and **Update all**.

For dev → prod promotion, use **Deployment pipelines** (Workspace → Deployment pipeline) with one workspace per stage. Parameterise the workspace name so `abfss://` paths don't need hand-editing per stage:

```python
workspace = notebookutils.runtime.context['currentWorkspaceName']
fl_path = f'abfss://{workspace}@onelake.dfs.fabric.microsoft.com/LH_Health.Lakehouse/Files/Landing/sparcs_2016.csv'
```

**Keep commits clean.** These notebooks carry megabytes of cell output (`SilverLayerDemo.ipynb` is 1.3 MB, almost all rendered tables). Strip before committing:

```bash
jupyter nbconvert --clear-output --inplace *.ipynb
```

---

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `TableAlreadyExistsException` | `.write` without `mode('overwrite')` | Add `.mode('overwrite')`, or `DROP TABLE` first |
| `[SCHEMA_NOT_FOUND] LH_Health.Bronze` | Lakehouse isn't schema-enabled, or schema not created | Recreate the Lakehouse **with schemas ticked**; run the `CREATE SCHEMA` cells |
| `Path does not exist: abfss://...` | Workspace name in path ≠ your workspace | Copy the real ABFS path from the Lakehouse Explorer |
| `AnalysisException: Table or view not found` | No Lakehouse attached to the notebook | Explorer → Add data source → Existing Lakehouse |
| `Total_Charges` is all `null` after cast | Cast ran before `regexp_replace`, so `"$1,234"` failed to parse | Strip `$` and `,` **first**, then cast |
| `Length_of_Stay` null for long stays | SPARCS encodes 120+ days as `"120 +"` | Handle with `when(...contains('+'), 120).otherwise(...)` |
| `Cost_Per_Day` is `Infinity` / `null` | Divide by zero or null `Length_of_Stay` | Guard with `when(col('Length_of_Stay') > 0, ...)` |
| Session start times out | No capacity assigned, or trial expired | Check workspace settings → License info |
| `Py4JJavaError: OutOfMemoryError` (local) | Default 1 GB driver heap vs 500 MB CSV | `.config("spark.driver.memory","8g")` or subset the data |
| Silver column `Birth_weight` unexpected | Case mismatch between read and write | Use identical casing on both sides |

**Reset and start clean:**

```python
spark.sql("DROP TABLE IF EXISTS LH_Health.Gold.Fact_Discharge_Enriched")
spark.sql("DROP TABLE IF EXISTS LH_Health.Gold.gold_hospital_summary")
spark.sql("DROP TABLE IF EXISTS LH_Health.Gold.dim_hospital")
spark.sql("DROP TABLE IF EXISTS LH_Health.Silver.silver_health_data")
spark.sql("DROP TABLE IF EXISTS LH_Health.Bronze.bronze_health_data")
```

This drops **all pipeline tables**. The landed CSV in `Files/Landing/` is untouched, so you can re-run Bronze immediately.

---

## Cost and cleanup

**Trial capacity (F64):** free for 60 days, ample for this project. Spark sessions auto-expire after ~20 minutes idle; stop them manually (**Stop session** in the notebook toolbar) to conserve capacity units.

**Storage:** ~500 MB CSV plus ~1.5 GB of Delta tables across the three layers. OneLake storage is billed separately from compute and is inexpensive at this scale.

**To tear down completely:** delete the workspace (**Workspace settings → Remove this workspace**). This removes the Lakehouse, all Delta tables, notebooks, and pipelines in one action — it is **not recoverable**, so export anything you want to keep first.

**Cost control on paid capacity:** pause the capacity in the Azure portal when idle (Azure → Microsoft Fabric → your capacity → **Pause**). Paused capacity bills storage only.
