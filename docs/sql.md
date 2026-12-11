# SQL queries

A Nominal data source runs both Compute and SQL queries. Choose the API for each
query in the panel editor with **Query API**; one panel can mix both. Switching
APIs keeps the SQL text and the Compute selections but does not translate
between them. New queries default to Compute.

## Setup

SQL uses the data source's Base URL, API key and Workspace RID. SQL runs over
gRPC on the same host and port, so the Base URL must use `https`. An `http` Base
URL works only when Nominal runs on the same machine as Grafana, such as Nominal
Desktop on `localhost` or `127.0.0.1`, and then gRPC uses plaintext HTTP/2.
Queries run in the configured Workspace RID, or in the API key's default
workspace when it is empty, and the key needs read access to that workspace's
data.

**Save & test** checks the API key, access to the Workspace RID when one is set,
and that the SQL service accepts the key and has a workspace to query. A SQL
problem is reported in the result message without failing the check, because
Compute queries still work.

## Writing queries

The editor runs the query when it loses focus, on Ctrl/Cmd+S and on
Ctrl/Cmd+Enter. In an empty editor, **Use time-series example** inserts a
starting query:

```sql
SELECT $__timeGroup(ts) AS "time", channel, AVG(value) AS "value"
FROM points_double
WHERE dataset_rid = '<your-dataset-rid>'
  AND channel IN ('temperature')
  AND $__timeFilter(ts)
GROUP BY 1, 2
ORDER BY 1
```

Queries on `points_double`, `points_int`, `points_string`, `points_struct`,
`logs` and `channels` must filter on `dataset_rid`. `time` and `timestamp` are
reserved words, so quote them as column names, as in `AS "time"`.

**Time series** needs a timestamp column and at least one numeric column, or a
string or boolean column named `value` as described below. String and boolean
columns become series labels, and each series is returned with only its own
samples, sorted by time. A null label becomes an empty string, or
`false` for a boolean column, and shares a series with that value. The first
timestamp column is the series time, and a null value in it fails the query.
Each series is named by its label values in column order, such as
`temperature car-1`. The numeric column's name comes first, such as
`avg_temp temperature car-1`, unless it is the query's only numeric column and
is named `value`. When a panel has more than one query, the query's letter comes
first, such as `A temperature car-1`, so series from different queries keep
different names. To show other names instead of the letters, rename the queries
in the query editor, such as `raw` and `avg`.
When a query returns more than one numeric column, such as `MIN(value)` and
`MAX(value)`, each series also gets a `column` label with the column's name,
because alert rules tell series apart by labels alone. Other columns, such as a
second timestamp, are left out with a notice. A result without both columns is
shown as a table with a notice, so use a Table, Stat or Bar chart panel for it.
**Table** returns rows and columns as the query produced them.

When a result has no numeric column, a string or boolean column named `value`
holds the values, and the other string and boolean columns are labels, as
above. Series are named by their label values, so in a State timeline panel
this query shows one row per channel without listing the channels:

```sql
SELECT ts AS "time", channel, tags, value
FROM points_string
WHERE dataset_rid = '<your-dataset-rid>'
  AND $__timeFilter(ts)
```

Alias another column `AS "value"` to use it as the values. When the result also
has a numeric column, `value` is a label like any other string column.

A Table panel shows string series one at a time, and a Grafana SQL expression
cannot read them, so set Format to **Table** for those.

Raw `points_string` queries reach the row limit sooner, and State timeline
draws the last state to the panel edge, so a truncated result can look current.
`ORDER BY ts DESC` keeps the newest rows.

Map columns such as `tags` are shown as `key=value` pairs, for example
`satellite=GOCE-1`. Keys and values with special characters are quoted so
Grafana's **Extract fields** transform can split them into fields.

## Logs

Set **Format** to **Logs** to show each row as a log line in Explore and in the
Logs panel. In an empty editor, **Use logs example** inserts a starting query:

```sql
SELECT ts, channel, message, args
FROM logs
WHERE dataset_rid = '<your-dataset-rid>'
  AND $__timeFilter(ts)
ORDER BY ts DESC
LIMIT 500
```

The first timestamp or date column is the log time, and a null value in it fails
the query. The text is the string column named `message`, ignoring case, or else
the first string column. A result with no timestamp or date column, or no string
column, is shown as a table with a notice.

Every other column is a label. A map column such as `args` or `tags` gives one
label per entry instead. An `args` entry uses its key as the label name. An
entry of another map gets the map's name in front, as in `tags.host`, and so
does an `args` entry whose key is already the name of a label from a column.
When two labels share a name, the first is kept, with columns before maps. Null
values are left out, and numbers, booleans and timestamps appear as text. To
drop the prefix, select the map as `args`, as in `tags AS args`, or select
entries as columns, as in `tags['host'] AS host`.

Every row is shown, even repeats. To merge them, use Grafana's deduplication
option in the log view.

Grafana colors rows by their `level` label, such as `error`, `warn` or `info`,
and groups by it in Explore's volume histogram. Without a `level` label, Grafana
guesses from words in the message, so a line that mentions an alert can show as
critical. To use a level stored under another key, rename it, as in
`args['severity'] AS level`.

To load more lines as you scroll, keep `$__timeFilter(ts)`, a `LIMIT`, and an
`ORDER BY ts` that matches the log order, with `ts` as the log time column. Use
`ORDER BY ts DESC` for newest first, the default, where scrolling loads older
lines, and `ORDER BY ts ASC` for oldest first, where it loads newer lines.
Without them, the first page still shows, but scrolling loads the wrong rows.
Infinite scrolling is on in Explore. In a dashboard, turn on the Logs panel's
**Enable infinite scrolling** option.

Each query's scroll page continues from the last line that query loaded, to the
nanosecond, so a millisecond with more lines than the `LIMIT` loads across
scrolls, and each query of a panel picks up where it stopped. On the first
page, the end of `$__timeFilter(ts)` moves to the end of its millisecond, up to
1 ms past the time picker. In Logs format, `$__timeFrom()` and `$__timeTo()`
reach 1 ns past each end of that range, so `<` and `>` comparisons keep lines at
the exact end.

Limits:

- Explore's volume histogram counts only the rows the query returned.
- With an `ORDER BY` against the log order, scrolling skips lines.
- Scrolling stops when a page adds no line the view shows, as when a level
  filter hides every new line.
- In a panel with several queries and a level filter, search filter or
  deduplication, a query's lines within a second of the range's edge can stay
  hidden.
- If as many lines as the `LIMIT` share one exact time, scrolling stops there.
  Raise the `LIMIT` to read past it. Lines stored with millisecond or coarser
  times share a time with every line in that millisecond.
- Comparing `$__timeFrom()` or `$__timeTo()` with `<=`, `>=` or `BETWEEN` also
  stops scrolling where as many lines as the `LIMIT` fall within two consecutive
  nanoseconds. `$__timeFilter(ts)` does not.
- Scrolling stops once the lines shown come within one second of the edge of
  the time range. If the last page loaded filled the `LIMIT` and ended within
  that second, any remaining lines are not shown, despite the panel saying "End
  of the selected time range". To see them, start the time range a few seconds
  earlier for newest first, or end it a few seconds later for oldest first.
  In a panel with several queries, a query's lines in that second wait until
  every query has reached it, so the first query to get there does not stop the
  others. They also show when another query fails and the page has nothing
  else new. A query whose first page already reaches that second still stops
  scrolling for all of them. In Explore with several data sources, a line of
  another data source within that second still stops scrolling, and lines
  held back there do not show.
- In Explore, changing the log order does not run the query again. Change the
  `ORDER BY` to match and run it.
- In a dashboard, the filter buttons in the Logs panel's log details have no
  effect on SQL queries.
- In a dashboard Logs panel that mixes data sources, Grafana sends every scroll
  request to the data source of the panel's first query, so SQL queries load
  more lines only when that query uses this data source.

## Macros

| Macro | Expands to |
| --- | --- |
| `$__timeFilter(ts)` | `ts BETWEEN TIMESTAMP '<from>' AND TIMESTAMP '<to>'` for the panel time range |
| `$__timeFrom()`, `$__timeTo()` | The start or end of the panel time range as a `TIMESTAMP` literal |
| `$__timeGroup(ts)` | `DATE_BIN` buckets at the panel interval |
| `$__timeGroup(ts, 1m)` | `DATE_BIN` buckets of a fixed duration |

Timestamps are UTC. Macros expand in the plugin backend, so alert rules run the
same SQL as panels. They expand anywhere in the query text, including comments
and quoted strings, so remove a macro rather than commenting it out.

## Dashboard variables

Grafana substitutes dashboard variables before the query runs. Write
`channel IN (${channel:sqlstring})` to use a variable in SQL. It works whether
the variable is single-value, multi-value, or has Include All. A value that
contains a double quote does not match in this form.

Plain `$channel` is quoted only for a multi-value or Include All variable, as
in `'a','b'`. Otherwise it is inserted as it is, with single quotes doubled, so
`channel = '$channel'` works only while Include All is off. Alert rules cannot
use dashboard variables.

A dashboard variable can also run a SQL query. Return one column to use each
row as both label and value, or return columns named `__text` and `__value`
for a separate label. Rows with a null value are skipped. Timestamps become
UTC text that `TIMESTAMP '$time'` accepts. Large numbers lose precision and
dates gain a midnight time, so cast them to text, as in `CAST(id AS VARCHAR)`.

This variable lists assets by name, and its value is the selected asset's RID:

```sql
SELECT title AS __text, asset_rid AS __value
FROM assets
ORDER BY 1
```

A builder query takes `$asset` in its asset field. Tables such as
`points_double` must filter on `dataset_rid`, so a SQL query joins `assets` to
reach the asset's data:

```sql
SELECT $__timeGroup(p.ts) AS "time", p.channel, AVG(p.value) AS "value"
FROM points_double p
JOIN assets a ON p.dataset_rid = a.dataset_rid
WHERE a.asset_rid IN (${asset:sqlstring})
  AND $__timeFilter(p.ts)
GROUP BY 1, 2
ORDER BY 1
```

To search as the user types in the dropdown, write `$__searchFilter` in the
query. It is empty until the user types, so this lists the first 500 assets and
then the assets whose names contain the typed text:

```sql
SELECT title AS __text, asset_rid AS __value
FROM assets
WHERE POSITION(lower('$__searchFilter') IN lower(title)) > 0
ORDER BY 1
LIMIT 500
```

Each search runs the query again, so keep it cheap.

SQL variables can use other variables and the time macros. A variable that
uses a time macro needs Refresh set to **On time range change**. A query that
reaches the SQL row limit keeps the rows up to the limit, and Grafana shows a
warning that the options are incomplete.

An edited variable is saved in a format that plugin versions without SQL
variables cannot read. A variable you never edit keeps working after a
downgrade.

## Annotations

A SQL query can draw dashboard annotations. Open **Dashboard settings →
Annotations → New annotation**, choose the Nominal data source, set **Mode**
to SQL, and write SQL or click **Use events example** to insert a starting query. Each returned row
draws one marker, or one shaded region when the row has an end time.

| Column | Use |
| --- | --- |
| `"time"` | Required. Where the marker is drawn. Quote it, because `time` is reserved in Nominal SQL. |
| `text` | Required. The annotation text. Without this column, the first string column is used. With no string column, Grafana draws nothing. |
| `"timeEnd"` | Optional. Makes the annotation a region from `"time"` to `"timeEnd"`. Quote it to keep its case. |
| `title` | Optional. The annotation title. |
| `tags` | Optional. Comma-separated tags. |

To use other column names, map them in the editor's field mapping.

The examples below use `IN (${asset:sqlstring})` with an `asset` dashboard
variable, as described in [Dashboard variables](#dashboard-variables). On a
dashboard without an `asset` variable, replace it with an asset RID in single
quotes.

Add a `LIMIT`, because every returned row draws a marker. Also limit the query
to the dashboard time range with `$__timeFilter` or `$__timeFrom()` and
`$__timeTo()`.

Events for an asset, drawn as regions. This is the **Use events example**
query:

```sql
SELECT e.start_time AS "time",
       e.start_time + e.duration_seconds * INTERVAL '1' SECOND AS "timeEnd",
       e.name AS title,
       e.description AS text,
       e.type AS tags
FROM event_assets AS ea
JOIN events AS e ON ea.event_rid = e.event_rid
WHERE ea.asset_rid IN (${asset:sqlstring})
  AND e.start_time <= $__timeTo()
  AND e.start_time + e.duration_seconds * INTERVAL '1' SECOND >= $__timeFrom()
ORDER BY e.start_time
LIMIT 1000
```

To show only some event types, add `AND e.type IN ('FLAG', 'ERROR')` to the
`WHERE` clause.

Runs as shaded regions. A run that has not ended has no end time, so this
draws it to the end of the time range. It uses `CASE` because `COALESCE`
rounds to whole seconds:

```sql
SELECT r.start_time AS "time",
       CASE WHEN r.end_time IS NULL THEN $__timeTo() ELSE r.end_time END AS "timeEnd",
       r.title AS text
FROM run_assets AS ra
JOIN runs AS r ON ra.run_rid = r.run_rid
WHERE ra.asset_rid IN (${asset:sqlstring})
  AND r.start_time <= $__timeTo()
  AND (r.end_time IS NULL OR r.end_time >= $__timeFrom())
ORDER BY r.start_time
LIMIT 1000
```

The moments a numeric channel rises through a threshold:

```sql
SELECT ts AS "time", value AS text
FROM (
  SELECT ts, value, LAG(value) OVER (PARTITION BY dataset_rid, channel, tags ORDER BY ts) AS prev
  FROM points_double
  WHERE dataset_rid IN (SELECT dataset_rid FROM assets WHERE asset_rid IN (${asset:sqlstring}))
    AND channel = 'temperature'
    AND $__timeFilter(ts)
) AS s
WHERE prev < 10 AND value >= 10
ORDER BY ts
LIMIT 1000
```

`PARTITION BY dataset_rid, channel, tags` keeps each series separate. A
multi-value `asset` variable brings several datasets, and one channel can carry
several tagged series in one dataset. Without the partition, interleaved rows
from different series read as crossings. A noisy signal that jitters around the
threshold crosses it often and draws a marker for each crossing.

To mark each change in a string channel instead, read from `points_string` and
use `WHERE prev IS NULL OR value <> prev`. The first row in the time range
always counts as a change. Remove `prev IS NULL OR` to hide it.

Event labels cannot be used as tags yet.

## Limits

The SQL service stops a query after 2 minutes. Results stop at Grafana's SQL
row limit, `row_limit` in the `[dataproxy]` section of the Grafana
configuration (1,000,000 rows by default), with a warning. Aggregate with
`$__timeGroup` instead of returning every point over a long time range. The
Nominal API also rate-limits SQL requests.

## Testing

The development setup in the [README](../README.md#development-and-e2e-testing)
applies to SQL. The browser test mocks query results, so it needs a local
Grafana but no Nominal credentials:

```sh
pnpm exec playwright test tests/sqlQueryEditor.spec.ts
```

The live SQL test in the README runs real queries against self-provisioned data.
