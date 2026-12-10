# Nominal data source for Grafana

Query Nominal assets, datasets and runs from Grafana dashboards, Explore and alert rules. The plugin reads numeric, string and log channels through Nominal's compute API, and runs Nominal SQL for anything the query builder does not cover.

![A Grafana dashboard showing Nominal channels](src/img/dashboard.png)

The full usage guide, covering queries, tag filters, variables and annotations, is in [src/README.md](src/README.md). It is the same page Grafana shows in its plugin catalog. SQL is described in [docs/sql.md](docs/sql.md).

## Requirements

- Grafana 12.4 or later. For Grafana 12.1 to 12.3, use plugin version 0.16.0.
- A Nominal account with access to the data you want to show.
- One of:
  - a Nominal API key, or
  - an OAuth client that Nominal registers for your Grafana, so that each user queries Nominal as themselves.

## Install

### From the Grafana plugin catalog

In Grafana, go to **Administration** > **Plugins and data** > **Plugins**, search for **Nominal**, and select **Install**.

Or install it from the command line and restart Grafana:

```sh
grafana cli plugins install nominal-nominalds-datasource
```

In Docker, set `GF_PLUGINS_PREINSTALL_SYNC=nominal-nominalds-datasource` to install the plugin when the container starts.

### From a GitHub release

Each [GitHub release](https://github.com/nominal-io/grafana-plugin-public/releases) has a signed plugin ZIP. Release tags have the form `nominal-grafana-plugin@<version>`:

```sh
VERSION=0.17.1
curl -fLO "https://github.com/nominal-io/grafana-plugin-public/releases/download/nominal-grafana-plugin@${VERSION}/nominal-nominalds-datasource-${VERSION}.zip"
unzip "nominal-nominalds-datasource-${VERSION}.zip" -d /var/lib/grafana/plugins/
```

Then restart Grafana. The ZIP holds backend binaries for Linux (amd64, arm64, arm), macOS (amd64, arm64) and Windows (amd64).

To install a release ZIP with the Grafana CLI or Docker instead, pass its URL:

```sh
grafana cli --pluginUrl "<ZIP URL>" plugins install nominal-nominalds-datasource
# Docker: GF_PLUGINS_PREINSTALL_SYNC=nominal-nominalds-datasource@<version>@<ZIP URL>
```

## Configure

Go to **Connections** > **Data sources** > **Add data source** and choose **Nominal**.

| Setting | Value |
| --- | --- |
| Base URL | Your Nominal API endpoint, including the `/api` path, for example `https://api.gov.nominal.io/api`. The URL depends on which Nominal deployment you use. SQL queries, dataset and run queries, and Nominal sign-in need `https`. |
| Authentication | **API key** or **Nominal sign-in (OAuth)**. See below. |
| Workspace RID | Recommended. Limits asset and dataset search to one workspace and sets the workspace SQL queries run in. When empty, search covers every workspace you can access, and SQL uses your default workspace. |

In Nominal, open **Settings** > **API keys** to create an API key. The Base URL and Workspace RID are shown on the same page.

Select **Save & test**. The check confirms that Grafana can reach Nominal and authenticate, shows the workspace name when a Workspace RID is set, and reports a SQL problem without failing, because asset queries can still work.

### API key

Every query runs with one Nominal API key, so every Grafana user who can use the data source sees what that key can see. Grafana stores the key encrypted and only the plugin backend uses it.

Use an API key for alert rules, recording rules, public dashboards and any other query that runs without a signed-in user.

### Nominal sign-in (OAuth)

Each Grafana user signs in to Nominal, and their queries run with their own Nominal permissions.

1. Add the data source with an `https` Base URL, set **Authentication** to **Nominal sign-in (OAuth)**, and select **Save & test** to save it. The check reports "OAuth Client ID is required" until you finish the next steps. To provision the data source instead, give it a fixed `uid`, as shown under Provisioning below.
2. Ask Nominal (or your Nominal administrator, if you run Nominal yourself) to register an OAuth client for your Grafana with this redirect URI:

   ```
   <Grafana root URL>/api/datasources/uid/<data source UID>/resources/oauth/callback
   ```

   The root URL is Grafana's `root_url` setting. The UID is in the data source's settings URL.
3. In the data source settings, enter the **OAuth Client ID**, and the **OAuth Client Secret** if one was issued.
4. Select **Save & test**. If you have not signed in to Nominal yet, the check confirms only that Nominal accepts the client.

Users sign in with **Sign in to Nominal** in the query editor. A dashboard opened while signed out sends the user to the Nominal sign-in page once per browser tab, and panels that need a sign-in show a warning. Queries that failed while signed out, including the asset, data scope and channel pickers, reload after sign-in.

Limits:

- Alert rules and recording rules cannot query an OAuth data source, because they run without a signed-in user. Use a second data source with an API key for alerting.
- Anonymous viewers and public dashboards cannot sign in, so their queries fail.
- Sign-ins are held in the memory of the Grafana server. Restarting Grafana or saving the data source settings signs every user out.
- A sign-in belongs to the Grafana org, login and user. Changing a login, or deleting a user and creating another with the same login, signs that user out of Nominal.
- Each Grafana server keeps its own sign-ins. With several Grafana replicas behind a load balancer, users must sign in on each replica unless the load balancer keeps a user on one replica.
- Turn off query and resource caching for a Nominal sign-in data source, and clear its cache before switching an existing data source to sign-in. This caching, a Grafana Enterprise and Grafana Cloud feature, stores results per data source and query, not per user, so one user can see another user's results. The plugin asks Grafana to skip the cache, but panels that use server-side expressions, Logs panels whose first query comes from another plugin, and browser tabs opened before the switch can't send that request.
- An API key saved before switching to OAuth is never sent.

### Provisioning

API key:

```yaml
apiVersion: 1
datasources:
  - name: Nominal
    type: nominal-nominalds-datasource
    jsonData:
      baseUrl: https://<your Nominal API host>/api
      workspaceRid: <workspace RID>
    secureJsonData:
      apiKey: ${NOMINAL_API_KEY}
```

Nominal sign-in. Set a fixed `uid`, because the redirect URI registered with Nominal contains it:

```yaml
apiVersion: 1
datasources:
  - name: Nominal
    uid: nominal
    type: nominal-nominalds-datasource
    jsonData:
      baseUrl: https://<your Nominal API host>/api
      workspaceRid: <workspace RID>
      authMode: oauth
      oauthClientId: <client ID>
    secureJsonData:
      oauthClientSecret: ${NOMINAL_OAUTH_CLIENT_SECRET}
```

## What you can query

- **Compute queries** read one channel of an asset, a run or a dataset.
  - Numeric channels return mean, min, max, first, last, count or variance per time bucket, or LTTB samples. Each bucket covers about one pixel of the panel, up to 10,000 points.
  - String channels return the most frequent value per bucket.
  - Log channels return log lines with arg filters and message search, and load older lines as you scroll.
  - Tag filters and **Split by** pick and separate tagged series, such as one per vehicle.
- **SQL queries** run Nominal SQL and return time series, tables or log lines. See [docs/sql.md](docs/sql.md).
- **Dashboard variables** list assets, datasets, runs, data scopes, channels, tag keys and tag values, or come from a SQL query.
- **Ad hoc filters** add tag filters to every Compute query on a dashboard.
- **Annotations** show Nominal events, or the rows of a SQL query, on dashboard panels.

[src/README.md](src/README.md) describes each of these in full.

## Troubleshooting

- **Save & test fails with "Failed to connect to Nominal API".** Check that the Base URL ends in `/api` and that Grafana can reach Nominal at that URL.
- **"Invalid API key - authentication failed".** The key is wrong, revoked or for a different Nominal environment than the Base URL.
- **"Unable to connect to Nominal API - check base URL".** Grafana cannot resolve or reach the host. Check the URL and any proxy or firewall between Grafana and Nominal.
- **"SQL queries will fail" after Save & test.** Asset queries can still work. SQL needs an `https` Base URL and a workspace: set a Workspace RID, or give the key a default workspace.
- **An asset or dataset is missing from search.** Search covers only the Workspace RID. A pasted RID from another workspace you can access still works.
- **"Sign in to Nominal to see this data" in OAuth mode.** The user has not signed in, or their sign-in was cleared by a Grafana restart, a settings save, a changed Grafana login or a different replica. Sign in from the query editor.
- **"a Grafana login is required to query this data source".** The query ran without a signed-in Grafana user, such as an alert rule or a public dashboard. Use an API key data source for these.
- **Nominal rejects the sign-in redirect.** Grafana's `root_url` must match the URL users open Grafana with, and the registered redirect URI must use the same data source UID.

Error messages from Nominal often end with an `errorInstanceId` or `sqlQueryId`. Include it when you contact Nominal support.

## Contributing

Development setup, tests and the release process are in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE)
