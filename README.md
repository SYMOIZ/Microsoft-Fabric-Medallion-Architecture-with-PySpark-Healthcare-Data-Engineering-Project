# Microsoft Fabric Medallion Architecture with PySpark — Healthcare Data Engineering Project

Build a production-style **Bronze → Silver → Gold** lakehouse in **Microsoft Fabric** using **PySpark** and **Delta Lake**, on a real 2.5M-row public healthcare dataset. Every notebook in this repo is the exact code from the accompanying YouTube walkthrough — clone it, run it, ship it.

> **What you'll learn:** medallion architecture, Delta tables in OneLake, data cleansing with PySpark, star-schema modelling (dim + fact), and the PySpark string functions you'll use every day.

![Platform](https://img.shields.io/badge/Microsoft-Fabric-0078D4)
![Engine](https://img.shields.io/badge/Apache-Spark-E25A1C)
![Language](https://img.shields.io/badge/PySpark-3.x-3776AB)
![Format](https://img.shields.io/badge/Delta-Lake-00ADD8)
![Level](https://img.shields.io/badge/level-beginner→intermediate-brightgreen)

---

## Table of Contents

- [What this project builds](#what-this-project-builds)
- [Architecture](#architecture)
- [The dataset](#the-dataset)
- [Repository contents](#repository-contents)
- [Prerequisites](#prerequisites)
- [Quickstart](#quickstart)
- [Step-by-step walkthrough](#step-by-step-walkthrough)
  - [Step 1 — Bronze: raw ingestion](#step-1--bronze-raw-ingestion)
  - [Step 2 — Silver: cleansing and typing](#step-2--silver-cleansing-and-typing)
  - [Step 3 — Gold: dimensions, facts, aggregates](#step-3--gold-dimensions-facts-aggregates)
  - [Bonus — PySpark string functions](#bonus--pyspark-string-functions-databricks)
- [Output tables reference](#output-tables-reference)
- [Known gotchas and how to fix them](#known-gotchas-and-how-to-fix-them)
- [Deployment](#deployment)
- [FAQ](#faq)

---

## What this project builds

A complete medallion lakehouse that takes a raw hospital discharge CSV and turns it into analytics-ready star-schema tables you can point Power BI at.

| Layer | Purpose | What comes out |
|---|---|---|
| 🥉 **Bronze** | Land raw data as-is, no business logic | `bronze_health_data` — every source column, all strings |
| 🥈 **Silver** | Clean, standardise, type-cast, enrich | `silver_health_data` — typed numerics, trimmed text, `Cost_Per_Day` |
| 🥇 **Gold** | Model for consumption | `dim_hospital`, `Fact_Discharge_Enriched`, `gold_hospital_summary` |

**Business questions the Gold layer answers:**
- What does an average inpatient stay cost, per hospital and per age group?
- Which facilities have the widest gap between charges and actual costs (profit margin)?
- Which discharges are high-cost outliers worth auditing?

---

## Architecture

```
  NY SPARCS CSV  (public open data)
         │
         ▼  spark.read.csv  •  header=true
┌────────────────────────────────────────────┐
│  🥉 BRONZE   LH_Health.Bronze              │
│  • Raw fidelity, zero business logic       │
│  • Column names sanitised for Spark SQL    │
│  → bronze_health_data (Delta)              │
└────────────────────────────────────────────┘
         │
         ▼  read Delta  •  clean + cast
┌────────────────────────────────────────────┐
│  🥈 SILVER   LH_Health.Silver              │
│  • Null profiling on key columns           │
│  • trim / upper standardisation            │
│  • "$1,234.56" → 1234.56  (double)         │
│  • Derived: Cost_Per_Day                   │
│  → silver_health_data (Delta)              │
└────────────────────────────────────────────┘
         │
         ▼  model
┌────────────────────────────────────────────┐
│  🥇 GOLD     LH_Health.Gold                │
│  • dim_hospital            (dimension)     │
│  • Fact_Discharge_Enriched (fact)          │
│  • gold_hospital_summary   (aggregate)     │
└────────────────────────────────────────────┘
         │
         ▼
   Power BI  /  SQL analytics endpoint
```

**Why medallion?** Each layer has one job. Bronze gives you a replayable source of truth, so a bug in cleansing logic never costs you the original data — you just re-run Silver. Silver centralises cleaning so ten downstream teams don't each write their own `regexp_replace`. Gold is shaped for the question being asked, not for the system that produced the data.

---

## The dataset

**NY SPARCS Hospital Inpatient Discharges (De-Identified), 2016** — a public, de-identified dataset published by the New York State Department of Health.

- **Source:** [health.data.ny.gov](https://health.data.ny.gov/) → search "Hospital Inpatient Discharges SPARCS De-Identified 2016"
- **Rows:** ~2.5 million discharge records
- **Grain:** one row per inpatient discharge
- **Key columns used here:** `Facility Name`, `Age Group`, `Gender`, `Length of Stay`, `Total Charges`, `Total Costs`, `Birth Weight`, `Zip Code - 3 digits`
- **Privacy:** already de-identified at source. No PHI, safe to use in demos.

The file used in the notebooks is named `Hospital_Inpatient_Discharges_(SPARCS_De-Identified)__2016_20251109.csv`. Any SPARCS year works — just update the path.

---

## Repository contents

| Notebook | Platform | What it covers |
|---|---|---|
| [`BronzeLayerDemo.ipynb`](BronzeLayerDemo.ipynb) | Microsoft Fabric | CSV ingestion, schema inspection, column-name sanitisation, first Delta write |
| [`SilverLayerDemo.ipynb`](SilverLayerDemo.ipynb) | Microsoft Fabric | Null profiling, `trim`/`upper`, currency parsing, type casting, derived columns |
| [`goldlayer.ipynb`](goldlayer.ipynb) | Microsoft Fabric | Dimension build, `groupBy` aggregates, `when`/`otherwise` flags, fact table |
| [`String Function.ipynb`](String%20Function.ipynb) | Databricks | Standalone lesson: 7 PySpark string functions on the Global Superstore dataset |

> ℹ️ The first three form the medallion pipeline and must run **in order**. `String Function.ipynb` is independent and targets **Databricks Unity Catalog** (`/Volumes/...`), not Fabric — see [Deployment](DEPLOYMENT.md#option-c--databricks-string-functions-notebook) for how to run it.

---

## Prerequisites

**For the Fabric medallion pipeline (notebooks 1–3):**
- A Microsoft Fabric workspace with capacity assigned (the [60-day free trial](https://app.fabric.microsoft.com/) is enough)
- A **Lakehouse** — the notebooks assume one named `LH_Health`
- The three schemas `Bronze`, `Silver`, `Gold` (requires a **schema-enabled** Lakehouse)
- Contributor or higher on the workspace

**For the string-functions notebook:**
- Any Databricks workspace (Community Edition works) with Unity Catalog, or adapt the read path

**Assumed knowledge:** basic Python. No Spark experience needed — the notebooks build it up.

---

## Quickstart

```bash
git clone https://github.com/dataworldsolution/YoutubeResource.git
cd YoutubeResource
```

Then:
1. Create a schema-enabled Lakehouse called `LH_Health` in your Fabric workspace.
2. Upload the SPARCS CSV to `Files/Landing/`.
3. Import the three notebooks (**Workspace → Import → Notebook**) and attach them to the Lakehouse.
4. Update the `abfss://` path in `BronzeLayerDemo.ipynb` cell 2 to match your workspace.
5. Run Bronze → Silver → Gold, top to bottom.

Full instructions, including permissions and scheduling: **[DEPLOYMENT.md](DEPLOYMENT.md)**.

---

## Step-by-step walkthrough

### Step 1 — Bronze: raw ingestion

**Notebook:** [`BronzeLayerDemo.ipynb`](BronzeLayerDemo.ipynb)

**1.1 — Point at the landed file.** OneLake paths follow `abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Files/<path>`:

```python
fl_path = 'abfss://HealthDataProject@onelake.dfs.fabric.microsoft.com/LH_Health.Lakehouse/Files/Landing/Hospital_Inpatient_Discharges_(SPARCS_De-Identified)__2016_20251109.csv'
```

**1.2 — Read the CSV.** Note there's no `inferSchema` — that's deliberate. Bronze reads everything as `string` so a malformed value can never fail ingestion. Typing is Silver's job.

```python
df = spark.read.format('csv').option('header','true').load(fl_path)
display(df)
```

**1.3 — Inspect the schema** with `df.dtypes` and `df.printSchema()`. Confirms every column landed as string and shows you the raw column names.

**1.4 — Sanitise column names.** Source headers contain spaces and hyphens (`Total Charges`, `APR-DRG Code`), which break Spark SQL unless you backtick-quote them everywhere. Fix it once, at the boundary:

```python
for col_name in df.columns:
    df = df.withColumnRenamed(col_name, col_name.replace(" ","_").replace("-","_"))
```

**1.5 — Handle the awkward one.** `Zip Code - 3 digits` becomes `Zip_Code___3_digits` (three underscores, from the space-hyphen-space). Collapse it:

```python
df = df.withColumnRenamed('Zip_Code___3_digits', "Zip_Code_3_digits")
```

**1.6 — Write the Delta table.** `mode('overwrite')` makes the notebook safely re-runnable:

```python
df.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Bronze.bronze_health_data')
```

**1.7 — Verify.** Always confirm the row count landed before moving on:

```python
df = spark.sql("select count(*) from LH_Health.Bronze.bronze_health_data")
display(df)
```

✅ **Result:** `LH_Health.Bronze.bronze_health_data` — all source columns, all strings, Spark-safe names.

---

### Step 2 — Silver: cleansing and typing

**Notebook:** [`SilverLayerDemo.ipynb`](SilverLayerDemo.ipynb)

**2.1 — Read Bronze back as Delta.** Silver never touches the CSV again — it reads the table Bronze produced:

```python
bronze_table_path = 'abfss://HealthDataProject@onelake.dfs.fabric.microsoft.com/LH_Health.Lakehouse/Tables/Bronze/bronze_health_data'
bronze_df = spark.read.format('delta').load(bronze_table_path)
```

**2.2 — Profile nulls before you clean.** You can't fix what you haven't measured:

```python
from pyspark.sql.functions import isnan, when, count, col

bronze_df.select([
    count(when(col(c).isNull() | isnan(c), c)).alias(c)
    for c in ['Age_Group','Gender','Length_of_Stay','Total_Charges']
]).show()
```

The list comprehension builds one `count` expression per column and evaluates them all in a **single pass** — far cheaper than four separate `.filter().count()` jobs.

**2.3 — Clean and cast.** The heart of the Silver layer:

```python
from pyspark.sql.functions import trim, upper, regexp_replace

clean_df = bronze_df \
    .withColumn('Age_Group',      trim(col('Age_Group'))) \
    .withColumn('Gender',         upper(trim(col('Gender')))) \
    .withColumn('Total_Charges',  regexp_replace('Total_Charges','[$,]',"").cast('double')) \
    .withColumn('Total_Costs',    regexp_replace('Total_Costs','[$,]',"").cast('double')) \
    .withColumn('Length_of_Stay', col('Length_of_Stay').cast('int')) \
    .withColumn('Birth_Weight',   col('Birth_Weight').cast('double'))
```

What each transformation earns you:

| Transformation | Problem it solves |
|---|---|
| `trim(Age_Group)` | `"18 to 29 "` and `"18 to 29"` grouping as two separate buckets |
| `upper(trim(Gender))` | `"f"`, `"F"`, `" F"` counted as three genders |
| `regexp_replace('[$,]')` then `.cast('double')` | `"$12,345.67"` is a string — you can't `avg()` it. Strip `$` and `,` first, or the cast silently returns `null` |
| `.cast('int')` on `Length_of_Stay` | Enables numeric comparison and averaging |

**2.4 — Add a derived metric.** Business logic belongs in Silver, computed once, reused everywhere:

```python
from pyspark.sql.functions import round

trans_df = clean_df.withColumn(
    'Cost_Per_Day',
    round(col('Total_Charges') / col('Length_of_Stay'), 1)
)
```

**2.5 — Write Silver:**

```python
trans_df.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Silver.silver_health_data')
```

> ⚠️ The notebook as recorded omits `.mode('overwrite')` here, so a second run throws `TableAlreadyExists`. See [Known gotchas](#known-gotchas-and-how-to-fix-them).

✅ **Result:** `LH_Health.Silver.silver_health_data` — properly typed, standardised, with `Cost_Per_Day`.

---

### Step 3 — Gold: dimensions, facts, aggregates

**Notebook:** [`goldlayer.ipynb`](goldlayer.ipynb)

**3.1 — Read Silver via Spark SQL:**

```python
silver_df = spark.sql("SELECT * FROM LH_Health.Silver.silver_health_data")
```

**3.2 — Build the hospital dimension.** A dimension is the distinct list of entities you slice by:

```python
dim_hospital = silver_df.select('Facility_Name').distinct() \
    .withColumnRenamed('Facility_Name','Hospital_Name')

dim_hospital.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Gold.dim_hospital')
```

**3.3 — Build the summary aggregate.** Pre-aggregating here means Power BI scans thousands of rows instead of millions:

```python
from pyspark.sql.functions import avg, round

gold_summary = silver_df.groupBy("Facility_Name","Age_Group").agg(
    round(avg("Total_Charges"), 2).alias("Avg_Cost_Per_Stay"),
    round(avg("Length_of_Stay"), 2).alias("Avg_Length_Stay")
)

gold_summary.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Gold.gold_hospital_summary')
```

**3.4 — Build the enriched fact table.** Fact = the measurable events (discharges), plus business-defined columns:

```python
from pyspark.sql.functions import when, col

fact_enriched = silver_df \
    .withColumn("Profit_Margin", col("Total_Charges") - col("Total_Costs")) \
    .withColumn("High_Cost_Flag", when(col("Total_Charges") > 50000, "Y").otherwise("N"))

fact_enriched.write.mode('overwrite').format('delta').saveAsTable('LH_Health.Gold.Fact_Discharge_Enriched')
```

`when(...).otherwise(...)` is PySpark's `CASE WHEN`. Encoding the "high cost" threshold once in Gold beats every analyst inventing their own cutoff.

✅ **Result:** three Gold tables, queryable from the SQL endpoint or Power BI Direct Lake.

---

### Bonus — PySpark string functions (Databricks)

**Notebook:** [`String Function.ipynb`](String%20Function.ipynb) — a standalone reference lesson on the Global Superstore dataset.

```python
df = spark.read.csv('/Volumes/ytdemo/data/demodata/GlobalSuperstore.csv/', header=True, inferSchema=True)
```

| # | Function | What it does | Example |
|---|---|---|---|
| 1 | `length()` / `char_length()` | Character count | `length("Customer Name")` |
| 2 | `upper()` / `lower()` / `initcap()` | `ALL CAPS` / `lowercase` / `Title Case` | `initcap('Product Name')` |
| 3 | `lit()` | Add a constant column | `lit("Superstore Order")` |
| 4 | `concat()` / `concat_ws()` | Join columns; `_ws` adds a separator | `concat_ws(", ", "Customer Name", "City")` |
| 5 | `substring()` | Extract by position (**1-indexed**) | `substring("Order ID", 1, 7)` |
| 6 | `instr()` | Position of a substring, `0` if absent | `instr("Product Name", "Table")` |
| 7 | `trim()` | Strip leading/trailing whitespace | `trim("Customer Name")` |

These are exactly the functions Silver leans on — this notebook is the "why" behind Step 2.

---

## Output tables reference

| Table | Layer | Grain | Notable columns |
|---|---|---|---|
| `LH_Health.Bronze.bronze_health_data` | Bronze | 1 row per discharge | All source columns, all `string` |
| `LH_Health.Silver.silver_health_data` | Silver | 1 row per discharge | `Total_Charges` `double`, `Length_of_Stay` `int`, `Cost_Per_Day` |
| `LH_Health.Gold.dim_hospital` | Gold | 1 row per hospital | `Hospital_Name` |
| `LH_Health.Gold.gold_hospital_summary` | Gold | 1 row per hospital × age group | `Avg_Cost_Per_Stay`, `Avg_Length_Stay` |
| `LH_Health.Gold.Fact_Discharge_Enriched` | Gold | 1 row per discharge | `Profit_Margin`, `High_Cost_Flag` |

---

## Known gotchas and how to fix them

These are real issues in the recorded notebooks. Left in deliberately — debugging them is part of the lesson.

| # | Symptom | Cause | Fix |
|---|---|---|---|
| 1 | `TableAlreadyExistsException` on re-running Silver or Gold | Those writes omit `.mode('overwrite')` | Add `.mode('overwrite')` to every `.write` |
| 2 | `Length_of_Stay` is `null` for long stays | SPARCS encodes 120+ days as the literal string `"120 +"`; `.cast('int')` returns `null` | Handle it explicitly: `when(col('Length_of_Stay').contains('+'), 120).otherwise(col('Length_of_Stay').cast('int'))` |
| 3 | `Cost_Per_Day` is `null` or `Infinity` | Division by a zero or null `Length_of_Stay` | Guard it: `when(col('Length_of_Stay') > 0, round(col('Total_Charges')/col('Length_of_Stay'), 1))` |
| 4 | Silver has both `Birth_Weight` and `Birth_weight` | The recorded cell writes to `'Birth_weight'` while reading `'Birth_Weight'` — Spark treats these as distinct | Use identical casing on both sides |
| 5 | Path not found on Silver | Silver hardcodes the Bronze `abfss://` path | Prefer `spark.read.table('LH_Health.Bronze.bronze_health_data')` — portable across workspaces |
| 6 | Gold row counts look inflated | `Fact_Discharge_Enriched` has no dedup or surrogate keys | Fine for a demo; join to `dim_hospital` on a real key for production |

---

## Deployment

Full setup, scheduling, CI/CD, and troubleshooting: **[DEPLOYMENT.md](DEPLOYMENT.md)**

Covers Fabric workspace and Lakehouse creation, data upload, notebook import and path rewiring, orchestrating the three layers with a Fabric Data Pipeline, connecting Power BI via Direct Lake, running on Databricks or local Spark instead, and a troubleshooting table.

---

## FAQ

**Do I need a paid Fabric capacity?**
No — the 60-day Fabric trial covers everything here. Databricks Community Edition works for the string-functions notebook.

**Can I run these outside Fabric?**
Yes. The PySpark is standard. Swap the `abfss://` paths for local or S3/ADLS paths and replace `display(df)` with `df.show()`. See [DEPLOYMENT.md](DEPLOYMENT.md#option-b--run-locally-with-open-source-spark).

**Why is Bronze not using `inferSchema`?**
Because inference on a 2.5M-row CSV costs a full extra scan, and it guesses. Bronze's contract is *land it exactly as it arrived*; Silver owns typing, where the rules are explicit and reviewable.

**Why `.distinct()` for the dimension instead of surrogate keys?**
Simplicity for the tutorial. Production dimensions want a surrogate key and SCD handling — a good next exercise.

**Can I use a different SPARCS year?**
Yes. Column names have been stable across years; update the filename in Bronze cell 2.

---

## Contributing

Issues and PRs welcome — especially fixes for the [known gotchas](#known-gotchas-and-how-to-fix-them). Please keep notebook outputs cleared in commits (`jupyter nbconvert --clear-output --inplace *.ipynb`) so diffs stay readable.

## License

MIT — see [LICENSE](LICENSE). The SPARCS dataset is public NY State open data, subject to its own terms.

---

<sub>**Keywords:** Microsoft Fabric tutorial · medallion architecture · Bronze Silver Gold · PySpark data engineering · Delta Lake · OneLake · Lakehouse · Azure Synapse Spark · healthcare data analytics · SPARCS dataset · star schema · Power BI Direct Lake · Databricks PySpark string functions</sub>
