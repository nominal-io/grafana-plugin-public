# Nominal

Bring Nominal time-series data into Grafana dashboards and Explore, with template-variable support for asset, dataset, data scope, and channel selectors. Use it to search Nominal assets and datasets, pick data scopes and channels, and visualize numeric, string, and log channels alongside the rest of your Grafana telemetry.

## Requirements

- Grafana 12.4 or later.
- A Nominal API key, or an OAuth client for [Nominal sign-in](#nominal-sign-in-oauth).
- Access to a Nominal API endpoint, such as `https://api.gov.nominal.io/api`.

## Install and configure

The Base URL, API key, and Workspace RID can all be copied from **Settings > API keys** in the Nominal app (e.g. https://app.gov.nominal.io/settings/org/api-keys).

1. In Grafana, go to **Connections** > **Data sources**.
2. Add the **Nominal** data source.
3. Set **Base URL** to your Nominal API endpoint, including the `/api` path.
4. Create a Nominal API key and paste it in **API Key**.
5. Recommended: set **Workspace RID**. It limits asset and dataset search, including `datasets` variables, to one workspace and selects the workspace SQL queries run in. Empty searches every workspace the key can access, and SQL uses the key's default workspace.
6. Select **Save & test**.

Grafana stores the API key as an encrypted secret and uses it only from the backend plugin, so it's never exposed to the browser. The health check verifies that Grafana can reach Nominal and authenticate with the configured key. With a Workspace RID set, it also confirms the key can see that workspace and shows its name.

### Nominal sign-in (OAuth)

With **Authentication** set to **Nominal sign-in (OAuth)**, each Grafana user signs in to Nominal from the query editor and queries run as that user, instead of with a shared API key.

1. Ask Nominal to register an OAuth client for your Grafana with the redirect URI `<Grafana root URL>/api/datasources/uid/<data source UID>/resources/oauth/callback`, where the root URL is Grafana's `root_url` setting.
2. Set **Authentication** to **Nominal sign-in (OAuth)** and enter the **OAuth Client ID**, plus the **OAuth Client Secret** if Nominal issued one. The Base URL must be `https`.

- Users must be signed in to Grafana; anonymous viewers can't sign in to Nominal.
- Sign-ins are held in the plugin's memory. Restarting Grafana or saving the data source settings signs every user out.
- Alert rules can't use a data source with Nominal sign-in. Use an API key data source for alerting.
- Turn off query and resource caching for a data source with Nominal sign-in, and clear its cache before switching an existing data source to sign-in. Grafana Enterprise and Grafana Cloud can cache results and share them between users. The plugin asks Grafana to skip that cache, but panels that use server-side expressions, Logs panels whose first query comes from another plugin, and browser tabs opened before the switch can't send that request.

## Query basics

Each query uses either **Compute** or **SQL**, chosen with **Query API** in the query editor. One panel can mix both.

Compute queries follow a three-step pattern:

1. Search for an asset by name, or paste a Nominal resource identifier (RID).
2. Pick a data scope from the asset.
3. Pick a channel from the data scope.

To query a dataset instead, set **Source** to **Dataset**. Search datasets (the list shows each dataset's start time when it has one), paste a dataset RID, or type `$` to use a dashboard variable. Then pick a channel; there is no asset or data scope. Switching **Source** changes nothing in the query until you pick an asset or a dataset, and picking one removes the other's fields. A kept channel is checked against the new source, which can fail if the new source has no channel of that name. Below the fields, the editor shows the dataset's data range and warns when the panel's time range does not overlap it.

A query can also use a run. Pick an asset and then a run of that asset to read only the run's time window. A run on its own uses the run's only asset, and a run with several assets asks you to pick one. With a multi-value asset variable, the query uses the one selected asset that is in the run. A run variable set to All reads the whole asset, so it needs an asset.

If the source holds several tagged series of the channel, such as one per vehicle, a query merges the points of the series it reads into one series. Add [tag filters](#tag-filters) to keep only some of them, or [Split by](#split-by) to get one series for each.

Queries can be used in any Grafana panel or in Explore.

A Compute query on a numeric or string channel uses Grafana's **Max data points** as the point budget of each series it returns. By default that is the panel width in pixels. To request fewer, set **Max data points** under the panel's **Query options**, or under **Options** on the query in an alert rule. The budget is capped at 10,000 points. Alert rules default to 43,200, so their queries include a notice when the budget is capped.

Numeric bucket aggregations omit buckets with a missing result in dashboards and alert rules. A numeric result such as zero or `NaN` is preserved.

## Tag filters

Once a channel is set, a Compute query on a numeric or string channel can add tag filters in the **Tags** section under it. The section starts collapsed unless the query already uses a filter or Split by, and collapsed it lists the filters and split keys in use. Each row has a tag key, an operator, and one or more values. Use `=` to keep series whose tag matches any of the values and `!=` to drop them. Rows are combined with AND, so a series must satisfy every row. A series without the key never matches `=` and always matches `!=`.

The key and value fields suggest tags of the channel in the panel's time range, narrowed by the other rows. You can also type any key or value, or a `$variable`; a multi-value variable expands to several values. A `=` row whose only value is a variable set to All is ignored, so All means no filter. Anywhere else, All expands to the variable's options, and a custom all value is passed through as one literal value, so leave the custom all value empty for variables used in `!=` rows and Split by. These keys are not suggested but can be typed: `ASSET_RID`, `DATA_SCOPE`, `RUN_RID`, `NOMINAL_CHANNEL`, and `_nominal_ingest_rid`. On an asset, keys already fixed by the data scope's series tags are not suggested either.

A key that holds a `$variable` with no value, or one that does not exist, fails the query. A value that names no variable is sent as written, so a value such as `$GPGGA` is matched literally. A row with values and no key fails the query. On a dashboard, a row without values is ignored, so removing a row's last value removes its filter. Alert rules and public dashboards send the saved query unchanged, so there a `=` row with a key and no values matches nothing. A `=` row whose values come from variables that resolve to nothing, such as a variable with no options, matches nothing, and such a `!=` row is ignored. If no series match the filters, the panel shows no data and a warning that names them. State timeline and status history panels show "Data does not have a time field" instead of "No data" there, because the warning is attached to a frame with no fields. With filter rows, an asset query whose data scope the asset lacks shows the same warning instead of an error, so an alert rule on it goes to No Data rather than Error. Log channels have their own filters, described under [Log](#log).

### Split by

**Split by** returns one series for each combination of values of the tag keys you pick, instead of merging them. It is available on numeric and string channels, in the **Tags** section under the filter rows, and log channels ignore it. The key list suggests tag keys of the channel, leaving out the hidden keys listed above and, on an asset, keys fixed by the data scope. Your filter rows do not narrow it, so a key a filter uses is still offered: `vehicle = [a, b]` with a split by `vehicle` gives one series for `a` and one for `b`. You can also type a key or a `$variable`; a multi-value variable expands to several keys. A split key that holds an unknown `$variable` fails the query.

Each series is named after the channel followed by `key=value` pairs, sorted by key, for example `speed stand=1 vehicle=a`. Every key also becomes a series label, so a legend or override can use `${__field.labels.vehicle}`. A series that lacks one of the split keys is dropped. A split that finds no series shows no data and a warning that names the split keys.

Filters and a split work together: the filters pick the series and the split separates them. Aggregations multiply with groups, so MEAN and MAX over two vehicles give four series, each with a `nominal.aggregation` label.

A split can return a very large amount of data, so before it runs, the query counts the series it would return: the values of the split key in its source, filters and time range, rounded out to 5 minutes. With several split keys it counts the combinations of their values. The size estimate is series × points × aggregations, with LTTB points counted twice and string points 8 times, because they take more space. A dashboard query fails when the estimate is above 2,000,000, and an alert query when it is above 4,000,000. A split of more than 10,000 series always fails. The error tells you to add tag filters, use fewer aggregations, or lower **Max data points** (for an alert rule, under **Options** on the query). For example, a dashboard split with 1000 points and one aggregation can return up to 2000 series. Counts are kept for 5 minutes. If the count fails, the query fails with that error. A dashboard shows at most 500 split series and adds a warning when there are more. An alert query returns every series. Each split query runs on its own, so a failed split does not affect the other queries of the panel.

## SQL queries

SQL queries run Nominal SQL in the data source's workspace. They need an `https` Base URL, and telemetry tables such as `points_double` must filter on `dataset_rid`:

```sql
SELECT $__timeGroup(ts) AS "time", channel, AVG(value) AS "value"
FROM points_double
WHERE dataset_rid = '<dataset-rid>'
  AND $__timeFilter(ts)
GROUP BY 1, 2
ORDER BY 1
```

`$__timeFilter(ts)` limits a timestamp column to the panel time range, `$__timeGroup(ts)` buckets it at the panel interval, and `$__timeFrom()` and `$__timeTo()` return the range bounds. Choose **Time series** to plot numeric columns, with string columns as series labels, or **Table** to see the rows as returned. Without a numeric column, a string column named `value` gives one series per label set for a State timeline panel. Choose **Logs** to show each row as a log line. See [Logs](https://github.com/nominal-io/grafana-plugin-public/blob/main/docs/sql.md#logs) for the columns and limits. Write `channel IN (${channel:sqlstring})` to use a variable in SQL. It works whether the variable is single-value, multi-value, or has Include All, but a value that contains a double quote does not match. Plain `$channel` is unquoted for a single value but quoted for multi-value or Include All.

Annotations can also run Nominal SQL. The query needs a `"time"` column and a text column, and the annotation editor's **Use events example** inserts a starting query. See [Annotations](https://github.com/nominal-io/grafana-plugin-public/blob/main/docs/sql.md#annotations) for the columns and more patterns.

## Event annotations

Annotations can show Nominal events on dashboard panels. Open **Dashboard settings** > **Annotations** > **New annotation** and choose the Nominal data source. The editor has an **Events** / **SQL** toggle, and Events is the default. SQL annotations are described above.

- **Asset** is required. Pick a fixed asset or a dashboard variable such as `$asset`; multi-value variables work.
- **Event types** limits the annotation to INFO, FLAG, ERROR, or SUCCESS events. Empty means all types.
- **Labels** limits it to events that have any of the chosen labels. The picker suggests labels from Nominal events, accepts custom values, and lists dashboard variables; a multi-value variable adds one label per value. Empty means all events.

Events that overlap the dashboard time range are shown. Instant events draw as markers and events with a duration draw as shaded regions. The tooltip text is the event description, and the event's labels and type appear as tags. An annotation loads at most 1,000 events, newest first, so older events in a busy range are dropped.

Grafana runs an annotation query once per dashboard, so every panel shows the events of every selected asset. With more than one asset, the tooltip starts with an `Asset: <title>` line. To tell assets apart, for example with one color each, add one annotation per asset.

Leave the custom all value of the asset variable empty. A value such as `.*` is passed through literally and the event search fails. With it empty, **All** expands to every asset.

Annotations run again on refresh, so new events appear after a dashboard refresh.

## Channel types

### Numeric

Most physical telemetry: temperatures, pressures, currents, vibration amplitudes.

Numeric channels expose an **Aggregation(s)** picker with two groups. Under **Raw points**, **LTTB** (Largest-Triangle-Three-Buckets) returns a subset of the actual samples, chosen to keep the visual shape of the signal. Every returned value is a real sample at its real timestamp. LTTB can't be combined with bucket aggregations: selecting it clears them, and selecting a bucket aggregation clears LTTB.

Under **Bucket aggregations**, each selected aggregation is computed per time bucket and returned as its own series:

- **Mean** — overall shape and trend. The default, and what most line charts want.
- **Min** / **Max** — catch extrema that a mean smooths away. Pair with Mean to render a banded series (min/max envelope around the mean).
- **First** / **Last** — the actual first or last sample value (and its real timestamp) inside each bucket, not a derived statistic. Use when you need a true `(value, time)` pair for sparse signals, or to correlate precisely with external events.
- **Count** — number of samples per bucket. Useful for sanity-checking decimation, spotting gaps, or detecting changes in sample rate.
- **Variance** — within-bucket spread. Flags noisy or unstable intervals without leaving the panel.

String channels always aggregate by **Mode** (the most-frequent value in each bucket); the aggregation picker doesn't apply. Log channels return raw entries without aggregation.

Selecting multiple aggregations at once returns each as its own series, so a single Time series panel can render min, max, and mean as three lines. To turn the same selection into a shaded min/max envelope around the mean, add a Grafana **Fill below to** field override on the min series (filling to max), which produces a banded view without changing the query. For exact values, spot-checks, or embedding numbers inside summary dashboards, swap the visualization to a Table panel.

Numeric channels carry their unit from Nominal, so axes and tooltips render with the correct symbol and scaling (for example, `°C`, `psi`, `m/s`). Symbols outside Grafana's built-in unit registry are appended verbatim as a suffix.

### String

Categorical telemetry: states, modes, fault codes.

A **State Timeline** panel colors each segment by string value over time, making state transitions visible at a glance. It's the right default for any signal that spends meaningful time in each state. For infrequent transitions or audit-style readouts, a **Table** panel reads more cleanly, with one row per value change and its timestamp.

### Struct

Records with named fields, for example from ROS or MCAP ingest. A Compute query reads one field of a struct channel as a numeric or string series. After you pick a struct channel, enter the field in **Field**: keys separated by dots and `[n]` for array elements, counted from 0, for example `meta.span.max` or `items[0].value`. A key that contains a dot, such as `a.b`, is stored as the nested keys `a` and `b`, so the path `a.b` reads it. A path that breaks these rules fails with a message that says so. The field can hold a single-value `$variable`. Then choose **Numeric** or **String**. To see which fields exist, click **Show sample**: it lists the fields of the channel's latest value in the panel's time range, with their values and types, and clicking one fills **Field** and its type. Fields that the latest value does not have are not listed. A numeric field takes the same aggregations as a numeric channel, and a string field aggregates by **Mode** like a string channel. Points where the field is missing or is not of the chosen type are left out, so a wrong path returns no data rather than an error. The panel then shows a warning that names the path. The legend names each series `<channel>.<path>`. A query on a struct channel without a field fails with a message asking for one. To read the whole struct as JSON, use a SQL query on `points_struct`.

### Array

Lists of numbers or strings at each timestamp, for example joint positions from ROS. A Compute query reads one element of an array channel, or all of them. After you pick an array channel, **Elements** offers **Index** and **All**.

With **Index**, enter the element, counted from 0. The editor sets 0 when you pick the channel or switch to **Index**. A query without an index, for example one whose channel is a `$variable`, reads element 0 and the panel shows a notice asking for an index. The index can hold a single-value `$variable`. An array of numbers gives a numeric series with the same aggregations as a numeric channel, and an array of strings gives a string series that aggregates by **Mode**. Points whose array has no element at the index are left out, so an index past the end returns no data rather than an error, and the panel shows a warning that names the index. **Show length** shows how many elements the channel's latest value in the panel's time range has, and warns when the index is past the end or the array is too long for **All**. The legend names each series `<channel>[n]`.

With **All**, the query returns one series per element, named `<channel>[n]` and labelled `index=n`, in one frame. Each point is the last array in its time bucket, so **Aggregation(s)** shows **Last** and there is no Mean, Min or Max. Each point is drawn at the time of that last sample in the bucket, so it can sit slightly apart from an **Index** query of the same element, which is drawn at the bucket's end. **Split by** does not apply. An array shorter than others leaves its missing elements empty. All works on arrays of up to 256 elements. Before it runs, the query reads the length of the channel's latest value in the time range, and if that is longer than 256 it fails with a message to use **Index** instead. The length is kept for 5 minutes per channel and source. If an older array in the range is longer, the query shows its first 256 elements and a warning. Arrays of numbers work in Time series, Heatmap (one row per element; set **Y bucket scale** to **Linear** for a numeric axis), Table and alert rules. Arrays of strings work in State timeline and Table. Every bucket carries the whole array, so an All query whose response from Nominal is larger than 64 MB fails with a message asking to narrow the time range or lower **Max data points**. Such a failure affects only that query, not the other queries of the panel; other queries have no such limit.

To aggregate several elements, for example the mean of each joint, add one query per index.

### Log

Event-style records with a message field. Grafana's **Logs** panel renders Nominal log records inline with other telemetry from the same dashboard; pair it with a numeric or string panel for an at-a-glance correlation between signals and logs.

A log channel query loads the newest 1,000 lines in the time range, and scrolling loads older ones. With the log order set to oldest first, scrolling loads only newer lines, so lines older than the first 1,000 do not load. Use newest first, or shorten the time range. Scrolling stops once the lines shown come within one second of the range's start, so if the last page loaded ended within that second, the lines left in it do not show. Start the time range a few seconds earlier to see them.

A log query can filter on the args of each line and search its message. Both narrow the lines before paging, so scrolling loads further matching lines.

Its filter rows sit in the **Args** section, which works like the **Tags** section of other channels. They offer four operators:

- `=` keeps lines whose arg equals one of the values, and `!=` drops them. Matching is exact.
- `=~` keeps lines whose arg matches a regular expression, and `!~` drops them. These take one pattern, written as [RE2](https://github.com/google/re2/wiki/Syntax) and matched anywhere in the value unless you anchor it with `^` or `$`.

Rows are combined with AND. On a line without the key, `=` and `=~` match nothing, and `!=` and `!~` match everything. The plugin rejects a pattern that does not compile and fails the query with a message, so nothing reaches Nominal.

The search field under the rows keeps lines whose message contains the text, ignoring case. Switch it to **Regex** to match an RE2 pattern, again anywhere in the message. The search applies when the field loses focus or you press Enter, and it is combined with AND with the rows.

The key and value fields suggest the args of the log lines the panel has loaded while the query is open in the editor. Args seen before a row narrowed the lines stay suggested, so after `host = h1` runs, the value field still offers the other hosts it saw. After the dashboard reloads, only args of lines that match the rows are suggested. You can still type any text or a `$variable`. In a regex row or a Regex search, a single-value variable is used as a pattern, and a multi-value variable becomes an alternation of its values, each matched literally. A Contains search uses a variable's text as it is, so a multi-value variable becomes text such as `{a,b}`. To match any of several values, switch the search to **Regex** and use `(?i)$v` to ignore case.

## Dashboards and template variables

Nominal supports Grafana dashboard variables for assets, datasets, data scopes, and channels, so dashboards can be re-pointed at a different asset, dataset, data scope, or channel without editing every panel individually.

### Where to define variable queries

1. Open your dashboard and click the gear icon, then **Variables**.
2. Select **New variable**.
3. Set **Type** to **Query**.
4. Set **Data source** to your Nominal data source.
5. Leave **Mode** on **Catalog** and enter one of the strings below (for example, `assets`), or choose **SQL** to write a Nominal SQL query.
6. Click **Run query** to preview, then **Apply**.

Chain variables by referencing earlier ones with `${var}`. For example, define `asset` first, then a `datascope` variable whose query is `datascopes(${asset})`. Grafana re-runs the child query whenever the parent changes.

### Variable queries

- `assets` returns up to 500 assets from the workspace, each shown by its title with the asset RID as the value. Use it as the top variable in a smaller asset-driven dashboard built from scratch.
- `assets($__searchFilter)` enables Grafana's dynamic dropdown search. Opening the dropdown loads unfiltered assets; typing in the dropdown re-runs the Nominal asset search with the typed text. Use this for large workspaces where the target asset might not be in the initially loaded result set.
- `assets(engine)` returns assets whose name, description, labels, or properties contain `engine`, ignoring case. Use this to scope a dashboard to a fleet or family when your assets share a naming pattern - `assets(turbine)`, `assets(pack)`, `assets(vehicle)`.
- `datasets` returns datasets and `datasets(<search>)` the ones matching the search text, most recently ingested first. Archived datasets are left out. Each option shows the dataset's name, followed by its RID when another listed dataset has the same name, and uses its RID as the value. The list holds at most 500 datasets, and a saved dataset that drops out of it is replaced by the variable's default, so use `datasets(<search>)` or `datasets($__searchFilter)` to narrow it.
- `runs` returns the 500 runs with the newest start, labelled `<title> · <start>` with the start in the dashboard's time zone, followed by the run number when another listed run has the same label, and uses the run RID as the value. `runs(${asset})` returns the runs of the selected asset, or of any selected asset when the variable is multi-value; with the asset variable on All it returns every run. Archived runs are left out. Add `$__searchFilter` as the last argument, as in `runs(${asset}, $__searchFilter)`, to search by text and reach runs outside the newest 500. Set the variable's **Refresh** to **On time range change**: the labels pick up a new dashboard time zone only when the variable refreshes.
- `runstart(${run})` and `runend(${run})` return the start and end of the selected run in epoch milliseconds. With several runs selected they return the earliest start and the latest end. `runend` returns `now` for a run that has not ended. They return nothing when the run variable is on All or unresolved, and skip runs that do not exist or that the user cannot view.
- `datascopes(${asset})` returns every data scope on the selected asset. Chain it directly under an `assets` variable so the data scope dropdown refreshes when the user picks a different asset. It does not take `$__searchFilter`: the dropdown already holds every scope on the asset, and typing filters them.
- `channels(${asset})` returns up to 5,000 channel names across all supported data scopes on the selected asset, deduplicated by name. Use it when your asset has a single primary data scope or when panels pin a literal data scope.
- `channels(${asset}, ${datascope})` returns channels filtered to the selected asset and data scope. This is the canonical pattern for production dashboards: pick an asset, pick its data scope, then pick a channel scoped to that pair.
- `channels(${asset}, ${datascope}, $__searchFilter)` enables Grafana's dynamic dropdown search for channels in the selected data scope. Use it for assets with large channel catalogs.
- `channels(${asset}, , $__searchFilter)` searches channels across all supported data scopes on the selected asset. The second argument is intentionally empty.
- `channels(${asset}, $__searchFilter)` is a shortcut for unscoped dynamic channel search, equivalent to `channels(${asset}, , $__searchFilter)`.
- `channels(${dataset})` returns the channels of the selected dataset. Chain it under a `datasets` variable named `dataset`. `channels(${dataset}, $__searchFilter)` adds dynamic dropdown search. A data scope argument is ignored, except that one naming a variable that does not exist returns an empty list, as it does for assets. `datascopes` of a dataset RID is empty.
- `tagKeys(${dataset})` returns the tag keys on the series of the selected dataset. For an asset, name the data scope too: `tagKeys(${asset}, ${datascope})`.
- `tagValues(${dataset}, system_id)` returns the values of the `system_id` tag on the dataset's series. For an asset, add the data scope: `tagValues(${asset}, ${datascope}, system_id)`. The key can be a variable, such as `tagValues(${dataset}, ${key})` under a `tagKeys` variable named `key`.
- Tag queries search the dashboard time range. Set the variable's **Refresh** to **On time range change** so the options follow it. They need a single dataset or asset, return nothing while an argument is unresolved, and leave out Nominal's internal tag keys. Options are sorted naturally and stop at 10,000.

For example, `tagValues(${dataset}, system_id)` under a variable named `drone` lists the drones in a flight dataset. Use `system_id = $drone` as a tag filter on a query, or turn on **Repeat options** to get one panel per selected drone.

Asset and dataset search also accept fixed text, such as `assets:engine` or `datasets:engine`. Channel search takes only `$__searchFilter`; to narrow a channel list to fixed text, use the variable's **Regex** option. `assets()` is equivalent to `assets`, and `assets:$__searchFilter` is equivalent to `assets($__searchFilter)`. The same holds for `datasets`.

Asset search text matches as a case-insensitive substring, the same as search in the Nominal app. Separate words with spaces to require each one: `assets(turbine north)` returns assets that contain both `turbine` and `north`.

Dataset search also ignores case, but it matches differently. It matches whole words in a dataset's name, description, labels, or properties, ignoring common English word endings, so `datasets(engines)` also finds `engine`. Search text of three or more characters also matches inside a dataset's name or description and finds close spellings there, so `datasets(urbin)` finds `turbine`, and `datasets(turbine north)` can return a dataset named `turbine`.

With Grafana Scenes enabled, Grafana also filters the returned options by their displayed names, allowing small typos, so typing in an asset or dataset dropdown shows only options whose names match. To list assets or datasets that match on description, labels, or properties, use fixed text such as `assets(engine)` or `datasets(engine)`.

With Grafana Scenes enabled, an asset, dataset, or channel search that is still in flight when you clear the search box can finish later and replace the unfiltered options, or show an error if it fails.
Closing and reopening the dropdown after a search can also show the previous search results with an empty search box.

In Grafana 12 with Scenes disabled, the variable editor saves a search marker for catalog and SQL queries that use `$__searchFilter`. For an existing variable, focus its query field, click outside it, then save the dashboard. When provisioning a variable query object, set its `target` field to `$__searchFilter` alongside the saved query text in `query`.

A channel query reads everything between the asset and `$__searchFilter` as the scope name, so a scope name can contain commas: `channels(${asset}, engine,north, $__searchFilter)`. A scope variable such as `${datascope}` also keeps a selected name with commas as one value.

To set the dashboard's time range to a query's run, select **Snap to run** beside the run in the query editor. A run that has not ended snaps to a range that ends now. The button is not shown in Explore.

To give a dashboard a link that does the same, add two hidden query variables on this data source, `run_start` with the query `runstart(${run})` and `run_end` with `runend(${run})`, where `run` is a `runs()` variable. Then add a dashboard link with the URL `${__url.path}?from=${run_start}&to=${run_end}` and **Include current template variable values** turned on. Selecting the link sets the time range to the run. The link needs Grafana Scenes: in Grafana 12 with Scenes disabled it opens a "Page not found" page.

When a query uses a run and the panel's time range extends past the run, the panel shades the time outside the run on time series panels. The shading covers the whole panel, including queries in the same panel that do not use a run. If the range misses the run entirely, a time series panel shows Grafana's **Zoom to data** button, which sets the time range to the run, and state timeline and status history panels show "Data does not have a time field" instead of "No data". Panels that read this panel through the **-- Dashboard --** data source also receive the hidden Run window series behind that button, and some panel types, such as bar chart and gauge, then show an error instead of "No data".

Plugin versions without run support ignore a query's run, so a query with an asset and a run reads the whole asset, and run variables stop loading.

### SQL variable queries

Choose **SQL** mode to fill a variable from Nominal SQL. Return one column to use each row as both label and value, or return columns named `__text` and `__value` for a separate label. Write `$__searchFilter` in the SQL to search as the user types in the dropdown. It is empty until they type. See [Dashboard variables](https://github.com/nominal-io/grafana-plugin-public/blob/main/docs/sql.md#dashboard-variables) for how values are converted, examples that filter a panel by asset and search assets by name, and what happens after a downgrade.

### Ad hoc filters

An **Ad hoc filters** variable on this data source adds tag filters to every Compute query on a numeric, string, or log channel in the dashboard. They are appended to each query's own filter rows and combined with AND. SQL queries ignore them, and so do queries in a panel that uses the **Mixed** data source. On Grafana 13.0 and later, with the `dashboardNewLayouts` feature (on by default), a panel set to **Mixed** whose queries all use this data source loads as a normal panel, so it gets the filters. A panel that combines several data sources does not, on any version. Alert rules do not carry them. Opening a panel in Explore turns the filters the panel applied into filter rows on the copied queries. A filter the panel left out, such as a log filter on an arg no line has, is not copied.

- `=`, `!=`, `=|` (one of), and `!=|` (none of) work on every query. Use `=|` to match several values.
- `=~` and `!~` work on log queries only. A numeric or string panel leaves them out and shows a warning that names them.
- `<`, `>`, `<=`, and `>=` work on no query. Every panel leaves them out with a warning. For several values, use `=|`.
- A filter that matches everything, such as `=~ .*` or an All selection, is ignored. So is a filter on `nominal.channel`, the label every log line carries for its channel, or on `nominal.aggregation`, the label of a series' aggregation.
- Values go through dashboard variable substitution, like the values in a query's own filter rows.
- On a numeric or string panel, filters apply to series tags: a key that the panel's source lacks gives no data for `=`, with a warning that names the filters, and changes nothing for `!=`. On a log panel, filters apply to line args: a `=` or `=~` filter on an arg that no line in the time range has is left out, and the panel shows a notice that names it. Scroll pages keep that choice, and each refresh checks again.

The key and value dropdowns suggest tags from the sources of the dashboard's queries on this data source: each asset data scope or dataset, one per value of a multi-value variable. Suggestions are narrowed by the other filters, stop at 10,000, and leave out the hidden keys listed under [Tag filters](#tag-filters). Only Compute queries on numeric and string channels add suggestions, and queries in a **Mixed** panel add none, except a **Mixed** panel that loads as a normal panel on Grafana 13.0 and later, as described above. When some sources cannot be searched, the suggestions from the others still show, with a warning on the variable. In Grafana 12 with Scenes disabled there are no suggestions, but you can still type keys and values.

In Explore, the log details "filter for" and "filter out" buttons add, flip, or remove a filter row on Compute log queries. SQL queries and internal labels are not affected. On a dashboard, the same buttons in a Logs panel add the label as an ad hoc filter, such as `level = error`.

Table cells have no filter buttons by default. To filter a dashboard by clicking a tag value in a table, split the query by the tag and set up the table panel:

1. Add the **Labels to fields** transformation, then **Merge series/tables**. The table gets one column per split key.
2. Add a field override for the tag columns (**Fields with name**, for example `vehicle`) with the property **Standard options > Cross-filter** in Grafana 13.4 (**Filter from values** in 13.3, **Filterable** in 13.1 and 13.2, **Ad-hoc filterable** before 13.1). Leave it off the time and value columns.

Clicking a `vehicle` cell then offers "filter for value" and "filter out value", which add `vehicle = <value>` or `vehicle != <value>` to the dashboard's ad hoc filters.

### Common patterns

**Single-asset multi-channel monitoring.** One named asset, several panels, no template variables. Each panel shows one or more channels from the asset's data scopes. This is the most common layout for a dedicated operations dashboard like "Test stand monitoring", "Motor qualification", or "Vehicle road test".

**Single-asset deep-dive.** Three chained variables (`assets($__searchFilter)`, `datascopes(${asset})`, `channels(${asset}, ${datascope}, $__searchFilter)`) drive every panel. Switching the asset cascades through scopes and channels automatically. Use this when you want one reusable dashboard that works for any asset with the same data scope and channel schema, including assets and channels outside the initially loaded option lists.

**Per-channel panel repeat.** A multi-value channel variable (`channels(${asset}, ${datascope}, $__searchFilter)` set to multi-value) combined with Grafana's panel **Repeat options** clones one panel per selected channel. The dashboard grows or shrinks based on the number of channels selected. The same repeat trick works on a multi-value asset variable when you want one panel per asset. Chained `datascopes()` and `channels()` variables need a single asset, so give them their own single-value asset variable.

## Troubleshooting

- If **Save & test** fails, confirm that the Base URL includes the `/api` path and that the API key is valid.
- If asset, dataset, or channel search fails, confirm that the data source can reach Nominal and that the API key has access to the requested data.
- If an expected asset or dataset is missing from search, check the **Workspace RID**: only assets and datasets in that workspace are listed, in the query editor and in `datasets` variables. Ones from other workspaces that the API key (or the signed-in Nominal user) can access still resolve when you paste their RID.

## Links

- Nominal: https://www.nominal.io/
- Documentation: https://docs.nominal.io/
- Source repository: https://github.com/nominal-io/grafana-plugin-public
