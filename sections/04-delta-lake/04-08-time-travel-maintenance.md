---
title: "Reference card: time travel and table maintenance"
section: S4 — Delta Lake
duration: ~6 min read
type: 📄 reference card (Udemy article — no video)
exam-domains: D3.1, D6.4
verified: docs.databricks.com, 2026-08-29; retention, VACUUM, OPTIMIZE and URLs re-checked 2026-12-24
---

> **📄 Reference card.** No video, nothing to run. Every default below was checked against
> the docs on the date in the header.

Lesson 4.3 travelled back in time and 4.4 ran `OPTIMIZE` and `VACUUM`. This card holds the
syntax, and — more importantly — the **retention numbers**, the place where questions on
this topic get specific.

---

## Reading the past

```sql
SELECT * FROM t VERSION   AS OF 123;
SELECT * FROM t TIMESTAMP AS OF '2026-08-18T22:15:12.013Z';
SELECT * FROM t@v123;                     -- version shorthand
SELECT * FROM t@20260818000000000;        -- timestamp shorthand
```

```python
spark.read.option("versionAsOf", 123).table("t")
spark.read.option("timestampAsOf", "2026-08-18").table("t")
```

## Going back for real

```sql
RESTORE TABLE t TO VERSION   AS OF 123;
RESTORE TABLE t TO TIMESTAMP AS OF '2026-08-18';
```

`RESTORE` requires `MODIFY` on the table. It is **not** a rewind: it writes a *new version*
whose contents match the old one, so the history is preserved and the restore itself is
auditable. That is why lesson 4.5's demo `MERGE` could be undone without the catalog
losing its 20 rows.

## Inspecting

```sql
DESCRIBE HISTORY t;
```

Returns one row per commit, newest first: the version, timestamp, user, the operation, and
two columns worth knowing — **`operationParameters`** (what was asked for) and
**`operationMetrics`** (what it did: rows added, files removed, and so on).

**In a query:** the docs show it as a subquery, `SELECT * FROM (DESCRIBE HISTORY t) WHERE
operation = 'OPTIMIZE'`. To get the latest version programmatically, lesson 4.3 reads it
into a DataFrame and takes `max(version)`.

---

## How far back can you actually go?

The two numbers are different, and that difference is the trap.

| Property | Default | Governs |
|---|---|---|
| `delta.logRetentionDuration` | **`interval 30 days`** | How long the *transaction log* is kept — i.e. how much history exists |
| `delta.deletedFileRetentionDuration` | **`interval 7 days`** | How long *unreferenced data files* survive before `VACUUM` may delete them |

**In practice you can time travel about 7 days by default**, not 30. On DBR 18.0 and above
(12.2 LTS and above for Unity Catalog managed tables) a time travel query for a version
older than `deletedFileRetentionDuration` is blocked, whether or not `VACUUM` has run. A
version that is only in the log is not a readable version.

To keep more, raise **both**. (On DBR 18.0 and above, `logRetentionDuration` must be
greater than or equal to `deletedFileRetentionDuration`.)

---

## VACUUM

```sql
VACUUM t;            -- FULL is the default
VACUUM t DRY RUN;    -- list what would be deleted, delete nothing
VACUUM t LITE;
VACUUM t FULL;
```

| Mode | What it does |
|---|---|
| `FULL` *(default)* | Deletes files outside the retention window **and** any file in the table directory the table does not reference |
| `LITE` | Uses the transaction log to find unreferenced files, without scanning the whole directory. Faster, but **raises an exception if the log has been pruned** |
| `DRY RUN` | Lists the candidates. Deletes nothing |

Three things to hold on to:

1. **`VACUUM` destroys time travel** beyond the retention threshold. The docs are explicit:
   the ability to query older versions is lost after running it.
2. **Retention is a table property.** Set `delta.deletedFileRetentionDuration`; on DBR 18.0
   and above `VACUUM` ignores a `RETAIN n HOURS` argument unless it is 0 hours. A safety
   check, `spark.databricks.delta.retentionDurationCheck.enabled`, guards against a
   dangerous `VACUUM` — and the correct instinct is to leave it on.
3. **Shallow clones of this table** survive it in Unity Catalog and break in the legacy
   Hive metastore. See the previous card.

**Trap:** "we need to reclaim storage immediately" is bait. Vacuuming with a tiny retention
can delete files that a long-running job has written but not yet committed.

---

## OPTIMIZE

```sql
OPTIMIZE t;
OPTIMIZE t WHERE order_date >= '2026-01-01';   -- partition or clustering key columns only
OPTIMIZE t ZORDER BY (customer_id);
OPTIMIZE t FULL;
```

Without a collocation clause and without liquid clustering, `OPTIMIZE` does **bin-packing**:
it rewrites many small files into fewer, evenly sized ones. That is the small-file problem,
and it is why the command exists.

| Clause | Effect |
|---|---|
| `WHERE` | Restrict compaction to a slice — cheaper on big tables. The filter may only use partition or clustering key columns |
| `ZORDER BY` | Collocate related data in the same files, so data skipping (per-file min/max statistics, lesson 4.4) rules out more files |
| `FULL` | Recluster after enabling liquid clustering or changing its keys. Files already clustered with the current keys are **not** rewritten (DBR 16.0+) |

**The current recommendation:** *"Databricks recommends liquid clustering for all new
tables instead of Z-ordering."* `ZORDER BY` is not allowed on a table that has liquid
clustering enabled. Section 12 goes into the layout eras properly — for now, know that
Z-ordering is the previous generation, and you will still meet it in existing code.

---

## Exam traps

- **30 days of log, 7 days of files.** Time travel is bounded by the *file* retention, so the
  practical window is the 7-day one. Answers that say "30 days" are usually the distractor.
- **`RESTORE` adds a version**, it does not erase history.
- **`VACUUM` is irreversible** and ends time travel past the threshold.
- **`DRY RUN` deletes nothing** — the answer whenever a question asks how to check first.
- **Liquid clustering over Z-ordering for new tables**, and the two are mutually exclusive.
- **`RETAIN n HOURS` no longer shortens retention** on DBR 18.0 and above. The table property does.

## Resources

- Time travel and history: https://docs.databricks.com/aws/en/tables/history
- VACUUM: https://docs.databricks.com/aws/en/tables/operations/vacuum
- VACUUM (SQL manual): https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum
- OPTIMIZE: https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize
- Data skipping: https://docs.databricks.com/aws/en/tables/data-skipping
