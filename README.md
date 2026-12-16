- [Nominal Datasource Grafana Plugin](#nominal-datasource-grafana-plugin)
  - [Plugin Architecture](#plugin-architecture)
  - [Quick Start](#quick-start)
    - [Development and E2E testing](#development-and-e2e-testing)
    - [Verify Plugin Installation](#verify-plugin-installation)
    - [Reviewer bootstrap](#reviewer-bootstrap)
  - [Installing Plugin on Existing Grafana Instances](#installing-plugin-on-existing-grafana-instances)
  - [Nominal sign-in (OAuth)](#nominal-sign-in-oauth)
  - [API Testing](#api-testing)
- [Docs and other references](#docs-and-other-references)

# Nominal Datasource Grafana Plugin

This repository contains **Nominal Grafana plugins** for integrating with the Nominal API.

## Plugin Architecture

This is a **production-ready Grafana data source plugin** with:

- **Go backend**: API key or per-user Nominal sign-in, and server-side processing
- **TypeScript frontend**: Modern React-based query editor and configuration UI
- **Full-stack integration**: Backend handles API calls, frontend provides intuitive interface
- **Enterprise features**: Authentication, caching, and optimized performance

> **Note**: Alternative implementations (pure TypeScript, panel plugin) are available in the [`archive/`](./archive/) directory for reference and development purposes.

For SQL setup, examples and local testing, see [SQL queries](docs/sql.md).

## Quick Start

### Development and E2E testing

(required for Playwright tests)

```sh
pnpm install

# Build and start development environment:
mage -v                    # Build Go backend
pnpm run build            # Build TypeScript frontend
pnpm run server           # Start Docker development environment (with pre-configured datasource)

# Run E2E tests (requires development environment):
pnpm run e2e              # Run Playwright tests
```

> **Note**: Use `pnpm run server` (development Docker) for testing - it includes pre-configured datasources that Playwright tests expect. The production build starts with unconfigured datasources and will cause test failures.

### Adding frontend resource routes

Use `src/resourceRoutes.json` for frontend resource paths and register their POST handlers in `pkg/plugin/resource_handler.go`. The Go tests check every manifest entry against the router without live credentials. Add handler tests for request and response behavior.

### Backend integration tests

The Go backend tests run without live Nominal credentials by default:

```sh
go test ./pkg/...
```

Live Nominal API checks are opt-in so normal CI and local unit tests do not
depend on external data or credentials.

Run the live health-check integration test with:

```sh
NOMINAL_LIVE_TESTS=1 \
NOMINAL_API_KEY=... \
go test -count=1 ./pkg/plugin -run TestLiveNominalCheckHealthIntegration
```

`NOMINAL_BASE_URL` is optional and defaults to `https://api.gov.nominal.io/api`.
For the shared local plugin `.env` credentials, use the staging API URL:

```sh
set -a
. ./.env
set +a

NOMINAL_LIVE_TESTS=1 \
NOMINAL_BASE_URL=https://api-staging.gov.nominal.io/api \
go test -count=1 ./pkg/plugin -run TestLiveNominalCheckHealthIntegration -v
```

To also run the live `QueryData` and SQL integration paths, point the test at staging.
The test creates a temporary asset, data scope, and dataset, ingests a CSV with numeric
and string channels, writes a log channel, waits once for the data to become queryable,
runs every query check against it, and archives the temporary asset and dataset
during cleanup. Waits stop a minute before the `go test` deadline, which covers
the whole run, so raise `-timeout` when ingest is slow.

```sh
set -a
. ./.env
set +a

NOMINAL_LIVE_TESTS=1 \
NOMINAL_BASE_URL=https://api-staging.gov.nominal.io/api \
go test -count=1 ./pkg/plugin -run TestLiveNominalQueries -v
```

Optional settings:

- `NOMINAL_WORKSPACE_RID`: workspace for queries and temporary test resources.
  Required when the key has no default workspace.

- `NOMINAL_ALLOW_DEFAULT_LIVE_WRITES=1`: allows the self-provisioning query
  test to create temporary resources against the default production base URL.
  Without this, set `NOMINAL_BASE_URL` explicitly for writeful live tests.

To check tag filters and the tag key and value routes, run the live test below with
the same environment. It creates a temporary dataset with two tagged vehicles and
archives it during cleanup.

```sh
NOMINAL_LIVE_TESTS=1 \
NOMINAL_BASE_URL=https://api-staging.gov.nominal.io/api \
go test -count=1 ./pkg/plugin -run TestLiveNominalTagFilters -v
```

### Verify Plugin Installation

After starting the container, verify the plugin is installed:

```sh
# Check if plugin directory exists
docker exec <container-name> ls -la /var/lib/grafana/plugins/nominal-nominalds-datasource/

# Should show:
# - module.js (frontend)
# - gpx_nominal_ds_linux_amd64 (backend binary)
# - plugin.json (metadata)
```

- **Build Output**: The build creates a production-ready Grafana image containing:

  - Built TypeScript frontend
  - Built Go backend
  - Nominal datasource plugin

- Access deployed instance at http://localhost:3000 (credentials from your `.env` file):

  1. Login with your configured credentials
  2. Go to **Configuration > Data sources**
  3. Click **Add data source**
  4. Look for **Nominal** in the list

### Reviewer bootstrap

For plugin catalog review setup, see:

- [REVIEW.md](./REVIEW.md)

Provisioned resources included in this repo:

- Datasource provisioning: `provisioning/datasources/datasources.yml`
- Dashboard provisioning provider: `provisioning/dashboards/dashboards.yml`
- Reviewer dashboard JSON: `provisioning/dashboards/json/nominal-review-dashboard.json`

> **Note**: Internal deployment tooling (Helm/ECR/production Docker build) is maintained in a private audit repository and intentionally omitted here.

## Installing Plugin on Existing Grafana Instances

If you already have Grafana running (cloud, self-hosted, or on-prem) and just need to install the plugin, download the pre-built plugin ZIP from [GitHub Releases](../../releases).
Releases are cut automatically via release-please when conventional commits land on `main`.

### Quick Install

```bash
# Download the latest release (replace VERSION with the GitHub release version)
VERSION="0.11.0"
curl -L "https://github.com/nominal-io/grafana-plugin-public/releases/download/${VERSION}/nominal-nominalds-datasource-${VERSION}.zip" \
  -o plugin.zip

# Extract to Grafana plugins directory
unzip plugin.zip -d /var/lib/grafana/plugins/

# Restart Grafana to load the plugin
sudo systemctl restart grafana-server
# or for Docker: docker restart <grafana-container>
```

### Configuration

Release artifacts created after Grafana grants public signing include a Grafana plugin signature. Install those ZIP files normally, without configuring Grafana to allow unsigned plugins.

Older unsigned ZIP files still require Grafana to explicitly allow the plugin:

```ini
# In grafana.ini or via environment variable
[plugins]
allow_loading_unsigned_plugins = nominal-nominalds-datasource

# Or as environment variable:
# GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS=nominal-nominalds-datasource
```

### Public release signing

Public signing follows Grafana's signing and review flow. Grafana must approve the plugin for public signing before a signed release can be cut successfully.

Configure this GitHub secret before cutting a release tag:

- `GRAFANA_PLUGIN_ACCESS_KEY`: the Grafana access policy token with `plugins:write` scope.

For a local signing check, build the plugin first and then run:

```bash
GRAFANA_ACCESS_POLICY_TOKEN="$GRAFANA_PLUGIN_ACCESS_KEY" \
  pnpm run sign
```

The local command maps `GRAFANA_PLUGIN_ACCESS_KEY` to `GRAFANA_ACCESS_POLICY_TOKEN` because that is the environment variable name Grafana's signing tool reads.

Do not commit tokens or generated signing output from `dist/`.

Signing without `rootUrls` is the public plugin path. Grafana approval is tied to the plugin ID, so if the plugin ID changes, the signing command may fail until the review submission is updated and Grafana approves that ID.

The release workflow also creates a GitHub provenance attestation for the signed plugin ZIP before running Grafana's release validator.

### Grafana review submission

Grafana does not require the first public review submission to be signed. For the initial review, package the plugin ZIP, run the validator, and submit the plugin through Grafana's plugin publishing flow with:

- Plugin ZIP URL
- ZIP SHA1 hash
- Source code URL
- Testing guidance
- Provisioning details from [REVIEW.md](./REVIEW.md)

After Grafana approves the plugin and grants its public signature level, cut a release tag so the release workflow can sign and publish the catalog-ready ZIP.

### Verify Installation

```bash
# Check plugin files exist
ls -la /var/lib/grafana/plugins/nominal-nominalds-datasource/

# Expected files:
# - module.js (frontend)
# - gpx_nominal_ds_linux_amd64 (backend binary for Linux)
# - gpx_nominal_ds_darwin_amd64 (backend binary for macOS Intel)
# - gpx_nominal_ds_darwin_arm64 (backend binary for macOS Apple Silicon)
# - plugin.json (metadata)
```

Then in Grafana UI:
1. Go to **Configuration > Data sources**
2. Click **Add data source**
3. Search for **Nominal**
4. Configure with your Nominal API key, base URL, and (recommended) workspace RID. To query Nominal as each Grafana user instead of with an API key, see [Nominal sign-in (OAuth)](#nominal-sign-in-oauth).

## How channel data is summarized

Channel queries split the time range into buckets, one per point in the panel's max data points (usually about one per pixel), and return one point per bucket.

- **Numeric channels** return the selected aggregations per bucket (mean by default). Mean, min, max, count and variance are drawn at the bucket's end. First and last point are drawn at their samples' own timestamps. LTTB returns real samples chosen to keep the line's shape.
- **String channels** return the most frequent value in each bucket, drawn at the bucket's end. A bucket holding a single sample is drawn at that sample's own timestamp, so sparse string channels show their real times.

## Nominal sign-in (OAuth)

With **Authentication** set to **Nominal sign-in (OAuth)**, each Grafana user signs in to Nominal and queries run as that user, instead of with a shared API key.

Setup:

1. Ask Nominal to register an OAuth client for your Grafana with this redirect URI, where the root URL is Grafana's `root_url` setting:

   ```
   <Grafana root URL>/api/datasources/uid/<data source UID>/resources/oauth/callback
   ```

2. In the data source settings, set **Authentication** to **Nominal sign-in (OAuth)** and enter the **OAuth Client ID**, plus the **OAuth Client Secret** if Nominal issued one. The Base URL must be `https`.

To provision the data source instead:

```yaml
jsonData:
  baseUrl: 'https://api.gov.nominal.io/api'
  authMode: 'oauth'
  oauthClientId: '<client ID>'
secureJsonData:
  oauthClientSecret: '<client secret>'
```

Signing in:

- Each user signs in with **Sign in to Nominal** in the query editor. Queries that failed while signed out, including the asset, data scope and channel selectors, reload after sign-in.
- Users must be signed in to Grafana; anonymous viewers can't sign in to Nominal. A sign-in belongs to the Grafana org, login and user, so changing a login, or deleting a user and creating another with the same login, signs that user out of Nominal.
- Sign-ins are held in the plugin's memory. Restarting Grafana or saving the data source settings signs every user out, and a user is signed out when Nominal stops accepting their sign-in. An open query editor shows **Sign in to Nominal** again on its next lookup.
- An API key saved before switching to OAuth is never sent.
- Alert rules can't use a data source with Nominal sign-in. Use an API key data source for alerting.
- Turn off query and resource caching for a data source with Nominal sign-in, and clear its cache before switching an existing data source to sign-in. Grafana Enterprise and Grafana Cloud can cache results and share them between users. The plugin asks Grafana to skip that cache, but panels that use server-side expressions, Logs panels whose first query comes from another plugin, and browser tabs opened before the switch can't send that request.

## API Testing

With Backend Plugin (Go + TypeScript): The backend plugin uses `/resources/` endpoints that route through the Go backend.

- Health Check

  ```sh
  curl "http://localhost:3000/api/datasources/uid/{UID}/health"
  # {"message":"Successfully connected to Nominal API","status":"OK"}
  ```

- Asset Search

  The backend exposes a fixed set of resource endpoints: `channels`, `assets`, `datascopes`, `channelvariables`, `search-assets`, `assets-by-rid`, `datasets` (POST, dataset search), `datasets-by-rid` (POST, exact dataset lookup by RID), `runs` (POST, run search), `runs-by-rid` (POST, exact run lookup by RID), `tag-keys` (POST, tag key search), `tag-values` (POST, tag value search) and `event-labels`, plus `oauth/start`, `oauth/callback`, `oauth/status` and `oauth/logout` for Nominal sign-in. Any other path returns 404. To call other Nominal APIs, use the API key directly against the Nominal base URL.

  ```sh
  curl -s -X POST "http://localhost:3000/api/datasources/uid/{UID}/resources/search-assets" \
    -H 'Content-Type: application/json' \
    -d '{"query":{"type":"searchText","searchText":""},"sort":{"field":"CREATED_AT","isDescending":true},"pageSize":10}' | jq
  ```

- Find Your Datasource

  ```sh
  # List all datasources
  curl -s "http://localhost:3000/api/datasources" | jq '.[] | {id, uid, name, type, url}'

  # Get specific datasource by ID
  curl -s "http://localhost:3000/api/datasources/{ID}" | jq '{id, uid, name, url, jsonData, secureJsonFields}'
  ```

  ```json
  {
    "id": 1,
    "uid": "P1E5984762EB73E39",
    "name": "nominal",
    "url": "",
    "jsonData": {
      "baseUrl": "https://api.gov.nominal.io/api"
    },
    "secureJsonFields": {
      "apiKey": true
    }
  }
  ```

# Docs and other references

- **Plugin dev docs**: https://grafana.com/developers/plugin-tools

- **Datasource**:

  - Overview https://grafana.com/developers/plugin-tools/how-to-guides/data-source-plugins/
  - Basic https://github.com/grafana/grafana-plugin-examples/tree/main/examples/datasource-basic
  - With backend https://github.com/grafana/grafana-plugin-examples/tree/main/examples/datasource-with-backend
  - Add auth for ds plugin https://grafana.com/developers/plugin-tools/how-to-guides/data-source-plugins/add-authentication-for-data-source-plugins

- **Panel type plugin**:

  - Panel plugins https://grafana.com/developers/plugin-tools/how-to-guides/panel-plugins/

- **Viz types**:

  - Visualizations https://grafana.com/docs/grafana/latest/panels-visualizations/visualizations/
  - Geomap https://grafana.com/docs/grafana/latest/panels-visualizations/visualizations/geomap/

- **Package, Sign, Publish**:

  - Package https://grafana.com/developers/plugin-tools/publish-a-plugin/package-a-plugin
  - Publish a plugin - signing https://grafana.com/developers/plugin-tools/publish-a-plugin/sign-a-plugin
  - Publish or update a plugin https://grafana.com/developers/plugin-tools/publish-a-plugin/publish-a-plugin
  - Publish a plugin FAQs https://grafana.com/developers/plugin-tools/publish-a-plugin/publish-faqs
  - Plugin policies https://grafana.com/legal/plugins/#what-are-the-different-classifications-of-plugins
