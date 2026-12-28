# Contributing

This page covers the development setup, tests and release process for the Nominal data source plugin. For installing and using the plugin, see [README.md](README.md) and [src/README.md](src/README.md).

## Development and E2E testing

```sh
pnpm install

mage -v          # Build the Go backend
pnpm run build   # Build the TypeScript frontend
pnpm run server  # Start the development Grafana in Docker, with provisioned data sources

pnpm run e2e     # Run the Playwright tests against the development Grafana
```

The Playwright tests expect the data sources that `pnpm run server` provisions. A Grafana without them fails the tests.

### Check the plugin in the development Grafana

After the container starts, check that the plugin is installed:

```sh
docker exec <container-name> ls -la /var/lib/grafana/plugins/nominal-nominalds-datasource/
```

The directory holds `module.js` (frontend), `gpx_nominal_ds_linux_amd64` (backend binary) and `plugin.json`.

Then open http://localhost:3000, log in with the credentials from your `.env` file, go to **Connections** > **Data sources** and select **Add data source**. **Nominal** is in the list.

### SQL

The development setup above applies to SQL. The SQL browser test mocks query results, so it needs a local Grafana but no Nominal credentials:

```sh
pnpm exec playwright test tests/sqlQueryEditor.spec.ts
```

The live query test, described under [Live Nominal tests](#live-nominal-tests), runs real SQL queries against data it creates. [docs/sql.md](docs/sql.md) describes SQL queries for users.

## Adding frontend resource routes

Use `src/resourceRoutes.json` for frontend resource paths and register their POST handlers in `pkg/plugin/resource_handler.go`. The Go tests check every manifest entry against the router without live credentials. Add handler tests for request and response behavior.

## Backend tests

The Go backend tests run without live Nominal credentials by default:

```sh
go test ./pkg/...
```

### Live Nominal tests

Live Nominal API tests are opt-in, so normal CI and local unit tests do not depend on external data or credentials. Set `NOMINAL_LIVE_TESTS=1` and `NOMINAL_API_KEY` to run them:

```sh
NOMINAL_LIVE_TESTS=1 \
NOMINAL_API_KEY=... \
go test -count=1 ./pkg/plugin -run TestLiveNominalCheckHealthIntegration
```

`NOMINAL_BASE_URL` is optional and defaults to `https://api.gov.nominal.io/api`. For the shared local plugin `.env` credentials, use the staging API URL:

```sh
set -a
. ./.env
set +a

NOMINAL_LIVE_TESTS=1 \
NOMINAL_BASE_URL=https://api-staging.gov.nominal.io/api \
go test -count=1 ./pkg/plugin -run TestLiveNominalCheckHealthIntegration -v
```

Other settings:

- `NOMINAL_WORKSPACE_RID`: the workspace for queries and temporary test resources. Required when the key has no default workspace.
- `NOMINAL_ALLOW_DEFAULT_LIVE_WRITES=1`: lets the tests that create temporary resources run against the default base URL. Without it, set `NOMINAL_BASE_URL` explicitly for those tests.

The live tests, each run with `-run <name>` and the environment above:

- `TestLiveNominalCheckHealthIntegration` runs **Save & test**.
- `TestLiveNominalRunSearch` lists runs through the `runs` resource route.
- `TestLiveNominalQueries` covers the `QueryData` and SQL paths. It creates a temporary asset, data scope and dataset, ingests a CSV with numeric and string channels, writes a log channel, waits once for the data to become queryable, runs every query check against it, and archives the temporary asset and dataset during cleanup.
- `TestLiveNominalTagFilters` covers tag filters and the tag key and value routes. It creates a temporary dataset with two tagged vehicles and archives it during cleanup.
- `TestLiveNominalEvents` covers event annotations. It creates an asset with an instant event and an event with a duration, checks the annotation frame and a label filter, and archives the asset during cleanup.

Waits stop a minute before the `go test` deadline, which covers the whole run, so raise `-timeout` when ingest is slow.

## Calling the plugin's API

The backend serves its health check and resource routes through the Grafana API. Find a data source's UID in its settings URL, or list the data sources:

```sh
curl -s "http://localhost:3000/api/datasources" | jq '.[] | {id, uid, name, type, url}'
```

Health check:

```sh
curl "http://localhost:3000/api/datasources/uid/{UID}/health"
# {"message":"Successfully connected to Nominal API","status":"OK"}
```

Asset search:

```sh
curl -s -X POST "http://localhost:3000/api/datasources/uid/{UID}/resources/search-assets" \
  -H 'Content-Type: application/json' \
  -d '{"query":{"type":"searchText","searchText":""},"sort":{"field":"CREATED_AT","isDescending":true},"pageSize":10}' | jq
```

The backend serves a fixed set of resource routes: `channels`, `assets`, `datascopes`, `channelvariables`, `search-assets`, `assets-by-rid`, `datasets` (dataset search), `datasets-by-rid` (exact dataset lookup by RID), `runs` (run search), `runs-by-rid` (exact run lookup by RID), `tag-keys` (tag key search), `tag-values` (tag value search) and `event-labels`, plus `oauth/start`, `oauth/login`, `oauth/callback`, `oauth/status` and `oauth/logout` for Nominal sign-in. Any other path returns 404. To call other Nominal APIs, use an API key directly against the Nominal base URL.

## Catalog review setup

[REVIEW.md](REVIEW.md) describes the setup for Grafana's plugin catalog review. The repository provisions:

- the data source: `provisioning/datasources/datasources.yml`
- the dashboard provider: `provisioning/dashboards/dashboards.yml`
- the review dashboard: `provisioning/dashboards/json/nominal-review-dashboard.json`

## Releases

Releases use release-please. When conventional commits land on `main`, release-please opens a release PR. Merging it creates a `nominal-grafana-plugin@<version>` tag, and the release workflow then builds, tests, signs and validates the plugin, creates a GitHub provenance attestation for the signed ZIP, and publishes the GitHub release.

### Signing

Public signing follows Grafana's signing and review flow. Grafana must approve the plugin for public signing before a signed release can be cut.

The release workflow needs the GitHub secret `GRAFANA_PLUGIN_ACCESS_KEY`: a Grafana access policy token with the `plugins:write` scope.

To check signing locally, build the plugin and then run:

```sh
GRAFANA_ACCESS_POLICY_TOKEN="$GRAFANA_PLUGIN_ACCESS_KEY" \
  pnpm run sign
```

Grafana's signing tool reads `GRAFANA_ACCESS_POLICY_TOKEN`, so the command maps the secret to that name. Do not commit tokens or the signing output in `dist/`.

Signing without `rootUrls` is the public plugin path. Grafana ties approval to the plugin ID, so if the plugin ID changes, signing can fail until the review submission is updated and Grafana approves the new ID.

### Grafana review submission

Grafana does not require the first public review submission to be signed. For the first review, package the plugin ZIP, run the validator, and submit the plugin through Grafana's plugin publishing flow with:

- the plugin ZIP URL
- the ZIP SHA1 hash
- the source code URL
- testing guidance
- the provisioning details from [REVIEW.md](REVIEW.md)

After Grafana approves the plugin and grants its public signature level, cut a release so the release workflow can sign and publish the catalog-ready ZIP.

## Grafana plugin development references

- [Plugin tools documentation](https://grafana.com/developers/plugin-tools)
- Data source plugins:
  - [Overview](https://grafana.com/developers/plugin-tools/how-to-guides/data-source-plugins/)
  - [Basic example](https://github.com/grafana/grafana-plugin-examples/tree/main/examples/datasource-basic)
  - [Example with a backend](https://github.com/grafana/grafana-plugin-examples/tree/main/examples/datasource-with-backend)
  - [Add authentication](https://grafana.com/developers/plugin-tools/how-to-guides/data-source-plugins/add-authentication-for-data-source-plugins)
- Packaging, signing and publishing:
  - [Package a plugin](https://grafana.com/developers/plugin-tools/publish-a-plugin/package-a-plugin)
  - [Sign a plugin](https://grafana.com/developers/plugin-tools/publish-a-plugin/sign-a-plugin)
  - [Publish or update a plugin](https://grafana.com/developers/plugin-tools/publish-a-plugin/publish-a-plugin)
  - [Publishing FAQs](https://grafana.com/developers/plugin-tools/publish-a-plugin/publish-faqs)
  - [Plugin policies](https://grafana.com/legal/plugins/#what-are-the-different-classifications-of-plugins)
