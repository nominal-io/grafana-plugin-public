import {
  DataSourceInstanceSettings,
  CoreApp,
  DataFrame,
  DataFrameType,
  DataQueryRequest,
  DataQueryResponse,
  DataTopic,
  FieldType,
  LoadingState,
  InternalTimeZones,
  ScopedVars,
  AdHocVariableFilter,
  DataSourceGetTagKeysOptions,
  DataSourceGetTagValuesOptions,
  GetTagResponse,
  MetricFindValue,
  TimeRange,
  createDataFrame,
  DataSourceWithToggleableQueryFiltersSupport,
  QueryFilterOptions,
  ToggleFilterAction,
} from '@grafana/data';
import { map, Observable } from 'rxjs';
import { DataSourceWithBackend, getDataSourceSrv, getTemplateSrv, config, type VariableInterpolation } from '@grafana/runtime';

import {
  NominalQuery,
  NominalDataSourceOptions,
  DEFAULT_QUERY,
  QUERY_TYPE_SQL,
  QUERY_TYPE_EVENTS,
  annotationMode,
  isCompleteComputeQuery,
  TagFilter,
  HIDDEN_TAG_KEYS,
  isRegexOperator,
} from './types';
import { sqlInterpolateVariable } from './utils/sqlInterpolation';
import { NominalVariableSupport } from './variables';
import { AnnotationEditor } from './components/AnnotationEditor';
import resourceRoutes from './resourceRoutes.json';
import {
  badRequestMessage,
  fetchRunsByRid,
  fetchTags,
  formatRunLabel,
  searchDatasets,
  searchRuns,
  tagSearchRange,
  type ResourceClient,
  type TagSource,
} from './utils/api';
import { ridType, ridValueCount } from './utils/rid';
import { adhocRows } from './utils/adhocFilters';
import { expandTemplateValues, interpolateRegex, interpolateTagFilters, isAllSelected } from './utils/templateValues';

// Uids of data sources that use Nominal sign-in, added by each DataSource as it is created. A uid is never
// removed, so an older instance from before a switch to sign-in cannot turn the cache skip off.
const signInUids = new Set<string>();

const SIGN_IN_REDIRECT_KEY = 'nominal-nominalds-datasource.sign-in-redirect';

function shouldRedirectToLogin(request: DataQueryRequest<NominalQuery>): boolean {
  const params = new URLSearchParams(window.location.search);
  if (request.app !== CoreApp.Dashboard || params.has('editPanel') || params.has('editview')) {
    return false;
  }
  // An embedded panel can't show the sign-in page, and an image render can't sign in.
  if (window.self !== window.top || config.bootData.user.authenticatedBy === 'render') {
    return false;
  }
  // Redirects once per tab, and again only after a query has succeeded there.
  try {
    if (window.sessionStorage.getItem(SIGN_IN_REDIRECT_KEY)) {
      return false;
    }
    window.sessionStorage.setItem(SIGN_IN_REDIRECT_KEY, 'true');
    return true;
  } catch {
    return false;
  }
}

// Grafana asks for the next page of logs with a range that ends at the millisecond of the oldest line
// it shows, or for oldest-first panels starts at the newest one's, and every query of the panel gets
// that range. A scroll session keeps each query's oldest and newest lines, so the query's next page can
// continue from its own line: from the line itself, not its whole millisecond, and from where this query
// stopped, not where another query did. Sessions are keyed by requestId, which Grafana keeps across a
// session's pages. The map is module-level because Grafana 13 dashboards send scroll requests
// through a different data source instance than the first query.
interface Edge {
  ms: number;
  nanos: number;
  id: string;
}
interface Edges {
  oldest: Edge;
  newest: Edge;
}
interface QueryScroll {
  query: string;
  edges: Edges;
  // The edges before the last page.
  before?: Edges;
  // Explore's last page of the query, which replay sends again.
  page?: DataFrame;
  // Ad hoc filter args that no line in the session's first range has. Scroll pages read parts of that range,
  // so they leave out the filters that need these args without checking again.
  missingArgs?: string[];
}
interface ScrollSession {
  // The session's first range starts here; a scroll page that starts later reads newer lines.
  from: number;
  mixed: boolean;
  // The last scroll page's direction and bound, to tell when Explore asks for that page again.
  bound?: string;
  queries: Map<string, QueryScroll>;
}

// A query as sent to the backend. Only request copies carry these fields; saved queries never do.
interface PageQuery extends NominalQuery {
  // The line a Logs scroll page continues from, and whether the page reads newer lines.
  scrollId?: string;
  scrollNewer?: boolean;
  // Set on every page that continues a scroll session, including one that has no line to continue from.
  scrollPage?: boolean;
  skipAdHocArgs?: string[];
  // The dashboard's ad hoc filters, kept apart so a log query can leave out one whose arg no line has.
  adHocFilters?: TagFilter[];
  // The RID text before interpolation, so backend errors can name the variable.
  templateSources?: { assetRid?: string; datasetRid?: string; runRid?: string };
}

const sessions = new Map<string, ScrollSession>();
// Dashboard Logs panels start a new session, and so a new entry, on every refresh that records a log page.
const maxSessions = 200;

// The ad hoc filter args that a log query's last first page found no line with, by data source and query
// signature. The next refresh sends them so its first page leaves those filters out from the start. The
// backend still checks each arg and runs the page again with the filter when lines have it.
const missingArgHints = new Map<string, string[]>();
const maxHints = 200;

const isLog = (frame: DataFrame) => frame.meta?.type === DataFrameType.LogLines;
const isOlder = (a: Edge, b: Edge) => a.ms < b.ms || (a.ms === b.ms && a.nanos < b.nanos);
const widen = (a: Edges, b: Edges): Edges => ({
  oldest: isOlder(b.oldest, a.oldest) ? b.oldest : a.oldest,
  newest: isOlder(a.newest, b.newest) ? b.newest : a.newest,
});
// A session's scroll pages repeat its query.
const querySignature = (q: PageQuery) =>
  JSON.stringify([
    q.queryType,
    q.rawSql,
    q.datasetRid,
    q.assetRid,
    q.runRid,
    q.dataScopeName,
    q.channel,
    q.channelDataType,
    q.tagFilters,
    q.adHocFilters,
    q.logSearch,
    q.logSearch && q.logSearchMode,
  ]);

// continuesFrom returns the line a query's scroll page continues from, or undefined for Grafana's range.
function continuesFrom(session: ScrollSession, q: QueryScroll, newer: boolean, bound: number): Edge | undefined {
  const edge = newer ? q.edges.newest : q.edges.oldest;
  // A bound at or past the query's own line comes from this or another query's lines. A bound short of
  // it means the lines between are hidden, by a level filter or dedup, or that Grafana lost pages the
  // session read.
  if (newer ? bound >= edge.ms : bound <= edge.ms) {
    return edge;
  }
  // A bound past every query's line from before the last page came from that page, whose hidden lines
  // the session has. That does not hold in a mixed panel, whose other data sources set bounds too.
  const pastBefore = (other: QueryScroll) =>
    !other.before || (newer ? bound > other.before.newest.ms : bound < other.before.oldest.ms);
  if (!session.mixed && [...session.queries.values()].every(pastBefore)) {
    return edge;
  }
  return undefined;
}

// lines returns a log frame's lines, which arrive newest first.
function lines(frame: DataFrame): Edge[] {
  const times = frame.fields.find((field) => field.type === FieldType.time);
  const ids = frame.fields.find((field) => field.name === 'id');
  return times?.values.map((ms, i) => ({ ms, nanos: times.nanos?.[i] ?? 0, id: ids?.values[i] })) ?? [];
}

// frameEdges returns a log frame's oldest and newest lines.
function frameEdges(frame: DataFrame): Edges | undefined {
  const all = lines(frame);
  return all.length ? { oldest: all[all.length - 1], newest: all[0] } : undefined;
}

// recordPage moves a query's session to take in a response's frame, and keeps page as the query's page to
// send again. A frame that continued from a line moves only that edge: lines that share a time cannot
// be ordered by time, so a time comparison cannot tell which of two tied lines is further along. A query
// whose signature changed starts over, even when its new page has no lines.
function recordPage(
  session: ScrollSession,
  target: PageQuery,
  query: string,
  frame: DataFrame | undefined,
  page?: DataFrame
) {
  const last = session.queries.get(target.refId);
  const q = last?.query === query ? last : undefined;
  const edges = frame && frameEdges(frame);
  if (!edges) {
    if (q) {
      session.queries.set(target.refId, { ...q, before: q.edges });
    } else {
      session.queries.delete(target.refId);
    }
    return;
  }
  const side = target.scrollId ? (target.scrollNewer ? 'newest' : 'oldest') : undefined;
  session.queries.set(target.refId, {
    query,
    edges: !q ? edges : side ? { ...q.edges, [side]: edges[side] } : widen(q.edges, edges),
    before: q?.edges,
    page,
    missingArgs: q ? q.missingArgs : frame?.meta?.custom?.missingAdHocArgs,
  });
}

// withLines adds the lines of an earlier page that a frame lacks, by id, keeping lines newest first.
// Explore drops a scroll page when another data source in the pane fails, but this run has already
// moved past that page. Explore can later ask for the page again with the same bound, for example
// after the log order is changed and changed back, so a repeated request sends the page again.
function withLines(frame: DataFrame, page: DataFrame): DataFrame {
  const rows = (df: DataFrame) => lines(df).map((line, i) => ({ line, row: [df, i] as const }));
  const shown = new Set(lines(frame).map((line) => line.id));
  const missing = rows(page).filter(({ line }) => !shown.has(line.id));
  if (missing.length === 0) {
    return frame;
  }
  const all = [...rows(frame), ...missing].sort((a, b) => b.line.ms - a.line.ms || b.line.nanos - a.line.nanos);
  const sorted = all.map((r) => r.row);
  return withRows(frame, sorted);
}

// withRows returns a frame of the given rows, each a frame and a row index in it.
function withRows(frame: DataFrame, rows: ReadonlyArray<readonly [DataFrame, number]>): DataFrame {
  return {
    ...frame,
    length: rows.length,
    fields: frame.fields.map((field, f) => ({
      ...field,
      values: rows.map(([df, i]) => df.fields[f].values[i]),
      nanos: field.nanos && rows.map(([df, i]) => df.fields[f].nanos?.[i] ?? 0),
    })),
  };
}

// Grafana stops scrolling for good once the oldest line shown, or the newest in an oldest-first panel,
// is within this many milliseconds of the range's edge (SCROLLING_THRESHOLD in Grafana's infinite scroll
// component).
const scrollStop = 1000;

// lastSecond returns which lines a page of several queries holds back: those within scrollStop of the
// range's edge, while another query's page still has new lines short of it, or a query of the page
// failed and the page still shows a new line. A sparse query reaches that second long before a dense
// one, and showing its lines there would end scrolling for every query. The held lines are past the
// query's recorded edge, so its next page reads them again. A query in reread compares its page with
// where it was before its last page, which Explore did not show.
function lastSecond(
  session: ScrollSession,
  frames: DataFrame[],
  newer: boolean,
  edge: number,
  failed: boolean,
  reread: string[],
  strict: string[]
) {
  const inSecond = (ms: number) => (newer ? ms >= edge - scrollStop : ms <= edge + scrollStop);
  const side = newer ? 'newest' : 'oldest';
  const fresh = (frame: DataFrame, e: Edge) => {
    const q = session.queries.get(frame.refId!);
    const last = (reread.includes(frame.refId!) ? q?.before : q?.edges)?.[side];
    return (
      !last || (strict.includes(frame.refId!) && e.id !== last.id) || (newer ? isOlder(last, e) : isOlder(e, last))
    );
  };
  const waiting = frames.some((frame) => {
    const end = frameEdges(frame)?.[side];
    return end && fresh(frame, end) && !inSecond(end.ms);
  });
  // Holding on failure with no new line outside that second would add nothing and end scrolling.
  const shows = frames.some((frame) => lines(frame).some((line) => !inSecond(line.ms) && fresh(frame, line)));
  return waiting || (failed && shows) ? inSecond : undefined;
}

// without returns a frame without the lines whose time drop matches.
function without(frame: DataFrame, drop: (ms: number) => boolean): DataFrame {
  const all = lines(frame);
  const keep = all.flatMap((line, i) => (drop(line.ms) ? [] : [[frame, i] as const]));
  return keep.length === all.length ? frame : withRows(frame, keep);
}

interface OAuthState {
  signedIn: boolean | undefined;
  signIns: number;
}

// Read-only lookups the editors repeat as pickers open and panels change. Other routes, including the tag lists the
// tag pickers already hold, always reach the backend.
const cachedRoutes = new Set([
  resourceRoutes.searchAssets,
  resourceRoutes.assetsByRid,
  resourceRoutes.channels,
  resourceRoutes.datasets,
  resourceRoutes.datasetsByRid,
  resourceRoutes.runs,
  resourceRoutes.eventLabels,
]);
const resourceCacheMs = 60_000;

// A dataset search that stopped early asks the user to try again, and a lookup by RID or exact name that found
// nothing may be for something just created, so neither is kept.
function keepsResponse(route: string, body: any, response: any): boolean {
  if (response?.partial) {
    return false;
  }
  if (route === resourceRoutes.assetsByRid || route === resourceRoutes.datasetsByRid) {
    return Object.keys(response ?? {}).length > 0;
  }
  return !(route === resourceRoutes.channels && body?.exactMatch && !response?.channels?.length);
}

// Grafana marks a request it cancelled for a newer one; Scenes drops those quietly but reports other errors.
const isCancelled = (error: unknown) => (error as { cancelled?: boolean } | undefined)?.cancelled === true;

const variableQueryError = (error: unknown, what: string) =>
  isCancelled(error)
    ? error
    : new Error(badRequestMessage(error, `Unable to load Nominal ${what} for the variable query.`));

function interpolateCatalogSearch(rawSearchText: string, scopedVars: ScopedVars): string | undefined {
  const interpolations: VariableInterpolation[] = [];
  const searchText = getTemplateSrv().replace(rawSearchText, scopedVars, undefined, interpolations);
  return interpolations.some(({ found }) => found === false) ? undefined : searchText;
}

const interpolateRids = (args: string[], scopedVars: ScopedVars): string[] =>
  args
    .flatMap((arg) => getTemplateSrv().replace(arg, scopedVars, 'csv').split(','))
    .map((rid) => rid.trim())
    .filter(Boolean);

function assertOneRid(fn: string, rid: string) {
  const count = ridValueCount(rid);
  if (count > 1) {
    throw new Error(`${fn}() needs one asset or dataset, but its variable has ${count} values.`);
  }
}

const isExactRow = (r: TagFilter, key: string, op: TagFilter['operator'], value: string) =>
  r.key === key && r.operator === op && r.values.length === 1 && r.values[0] === value;

const canFilterKey = (query: NominalQuery, key: string) =>
  query.queryType !== QUERY_TYPE_SQL && !HIDDEN_TAG_KEYS.includes(key);

type RunWindow = { rid: string; title: string; startMs: number; endMs?: number; missed?: boolean };

// Adds a region over the time outside the runs the response's frames carry. When every frame missed its run
// and the panel is a time series, it also adds one hidden "Run window" series spanning the runs, so the panel
// offers Zoom to data, which snaps to them.
function withRunShading(response: DataQueryResponse, request: DataQueryRequest<NominalQuery>): DataQueryResponse {
  if (request.panelPluginId === 'logs') {
    return response;
  }
  const runs = new Map<string, RunWindow>();
  let refId = '';
  for (const frame of response.data as DataFrame[]) {
    const run: RunWindow | undefined = frame.meta?.custom?.runWindow;
    if (run && !runs.has(run.rid)) {
      runs.set(run.rid, run);
      refId ||= frame.refId ?? '';
    }
  }
  if (runs.size === 0) {
    return response;
  }
  const from = request.range.from.valueOf();
  const to = request.range.to.valueOf();
  const sorted = [...runs.values()].sort((a, b) => a.startMs - b.startMs);
  const gaps: Array<[number, number]> = [];
  let covered = from;
  for (const { startMs, endMs = Infinity } of sorted) {
    if (covered < Math.min(startMs, to)) {
      gaps.push([covered, Math.min(startMs, to)]);
    }
    covered = Math.max(covered, endMs);
  }
  if (covered < to) {
    gaps.push([covered, to]);
  }
  const text = `Outside ${sorted.length > 1 ? 'runs' : 'run'} ${sorted.map((run) => run.title).join(', ')}`;
  const column = (name: string, type: FieldType, values: unknown[]) => ({ name, type, values });
  const starts = gaps.map(([start]) => start);
  const ends = gaps.map(([, end]) => end);
  const each = (value: unknown) => gaps.map(() => value);
  const region = createDataFrame({
    name: 'outside-run',
    refId,
    meta: { dataTopic: DataTopic.Annotations },
    fields: [
      column('time', FieldType.time, starts),
      column('timeEnd', FieldType.time, ends),
      column('isRegion', FieldType.boolean, each(true)),
      column('text', FieldType.string, each(text)),
      column('color', FieldType.string, each('rgba(128, 128, 128, 0.15)')),
    ],
  });
  // Grafana offers Zoom to data only on time series panels with no data in range. A Mixed sub-request holds only
  // this data source's queries, so it cannot tell whether the whole panel missed.
  const wholePanelMissed =
    request.panelPluginId === 'timeseries' &&
    !/^mixed-/.test(request.requestId ?? '') &&
    !response.errors?.length &&
    (response.data as DataFrame[]).every((frame) => frame.meta?.custom?.runWindow?.missed === true);
  // Boolean values keep Stat and Gauge panels reading this panel through the Dashboard data source from drawing
  // the series, and a null value snaps to the wrong range on Grafana 13.
  const hide = { custom: { hideFrom: { viz: true, legend: true, tooltip: true } } };
  const startMs = sorted[0].startMs;
  const endMs = sorted.some((run) => run.endMs === undefined)
    ? Math.max(startMs, Date.now())
    : Math.max(...sorted.map((run) => run.endMs!));
  const runWindow = createDataFrame({
    name: 'Run window',
    refId,
    fields: [
      { ...column('time', FieldType.time, [startMs, endMs]), config: hide },
      {
        ...column('value', FieldType.boolean, [true, true]),
        config: { displayNameFromDS: 'Run window', custom: { ...hide.custom, axisPlacement: 'hidden' } },
      },
    ],
  });
  return {
    ...response,
    data: [...response.data, ...(gaps.length ? [region] : []), ...(wholePanelMissed ? [runWindow] : [])],
  };
}

export class DataSource
  extends DataSourceWithBackend<NominalQuery, NominalDataSourceOptions>
  implements DataSourceWithToggleableQueryFiltersSupport<NominalQuery>
{
  usesOAuth: boolean;

  // Filtering for a row that is already there removes it, so a second click undoes the first, and filtering for a
  // key replaces its other rows. Filtering out replaces an include of that value and keeps an exclusion that is
  // already there, so repeated clicks leave the value excluded.
  toggleQueryFilter(query: NominalQuery, { type, options: { key, value } }: ToggleFilterAction): NominalQuery {
    if (!canFilterKey(query, key)) {
      return query;
    }
    const operator: TagFilter['operator'] = type === 'FILTER_FOR' ? '=' : '!=';
    const rows = query.tagFilters ?? [];
    const present = rows.some((r) => isExactRow(r, key, operator, value));
    const replacesKey = type === 'FILTER_FOR' && !present;
    const kept = rows.filter((r) => (replacesKey ? r.key !== key : !isExactRow(r, key, '=', value)));
    return { ...query, tagFilters: present ? kept : [...kept, { key, operator, values: [value] }] };
  }

  queryHasFilter(query: NominalQuery, { key, value }: QueryFilterOptions): boolean {
    return canFilterKey(query, key) && (query.tagFilters ?? []).some((r) => isExactRow(r, key, '=', value));
  }

  constructor(instanceSettings: DataSourceInstanceSettings<NominalDataSourceOptions>) {
    super(instanceSettings);

    this.variables = new NominalVariableSupport(this);
    this.annotations = {
      QueryEditor: AnnotationEditor,
      prepareQuery: ({ target }) => {
        if (annotationMode(target) === QUERY_TYPE_EVENTS) {
          return { refId: 'Anno', ...target, queryType: QUERY_TYPE_EVENTS };
        }
        // The time series shape drops string columns, and annotation text lives in them.
        return { ...target, queryType: QUERY_TYPE_SQL, format: 'table' } as NominalQuery;
      },
    };
    this.usesOAuth = instanceSettings.jsonData?.authMode === 'oauth';
    if (this.usesOAuth) {
      signInUids.add(this.uid);
    }
  }

  // Sign-in state shared by every query editor of this data source. `signIns` counts signed-out to signed-in
  // transitions so editors can reload the lookups that failed while signed out.
  private oauthState: OAuthState = { signedIn: undefined, signIns: 0 };
  private oauthListeners = new Set<() => void>();
  private oauthStatusRequest?: Promise<boolean>;

  subscribeOAuthState = (listener: () => void) => {
    this.oauthListeners.add(listener);
    return () => {
      this.oauthListeners.delete(listener);
    };
  };

  getOAuthState = () => this.oauthState;

  private setOAuthSignedIn(signedIn: boolean) {
    if (signedIn === this.oauthState.signedIn) {
      return;
    }
    const signIns = this.oauthState.signedIn === false && signedIn ? this.oauthState.signIns + 1 : this.oauthState.signIns;
    this.oauthState = { signedIn, signIns };
    this.resourceCache.clear();
    this.oauthListeners.forEach((listener) => listener());
  }

  // Responses of cached routes by route and body. One instance serves one browser, so with Nominal sign-in it holds
  // one user's lookups, and a sign-in change clears it.
  private resourceCache = new Map<
    string,
    { at: number; requestId?: string; settled: boolean; response: Promise<any> }
  >();

  /**
   * Posts to one of the backend's resource routes. Grafana's own error toast is off, so each caller decides what a
   * failure shows. With Nominal sign-in, a 401 rechecks the sign-in, which brings up the sign-in prompt when the
   * backend no longer holds one. A lookup the editors repeat is answered from the last 60 seconds of responses, and
   * identical lookups in flight share one request.
   */
  resource<T = any>(route: string, body?: unknown, requestId?: string): Promise<T> {
    if (!cachedRoutes.has(route)) {
      return this.sendResource<T>(route, body, requestId);
    }
    const now = Date.now();
    this.resourceCache.forEach((entry, key) => now - entry.at >= resourceCacheMs && this.resourceCache.delete(key));
    const key = JSON.stringify([route, body]);
    const cached = this.resourceCache.get(key);
    // Grafana cancels a request when the next one with its request id starts, so a request in flight is shared only
    // when neither side has one.
    if (cached && (cached.settled || (!requestId && !cached.requestId))) {
      return cached.response;
    }
    const entry = { at: now, requestId, settled: false, response: this.sendResource<T>(route, body, requestId) };
    this.resourceCache.set(key, entry);
    const forget = () => this.resourceCache.get(key) === entry && this.resourceCache.delete(key);
    entry.response.then((response) => {
      entry.settled = true;
      if (!keepsResponse(route, body, response)) {
        forget();
      }
    }, forget);
    return entry.response;
  }

  // Variable queries always reach the backend, so refreshing a variable lists what Nominal holds now.
  private uncached: ResourceClient = {
    uid: this.uid,
    resource: (route, body, requestId) => this.sendResource(route, body, requestId),
  };

  private sendResource<T>(route: string, body: unknown, requestId?: string): Promise<T> {
    // Grafana Enterprise and Cloud can cache resource responses per data source, shared by every user. With Nominal
    // sign-in, responses depend on who is signed in, so those calls skip Grafana's cache.
    const headers = signInUids.has(this.uid) ? { 'X-Cache-Skip': 'true' } : undefined;
    const options = { requestId, showErrorAlert: false, headers };
    return this.postResource<T>(route, body, options).catch((error) => {
      if (this.usesOAuth && error?.status === 401 && route !== resourceRoutes.oauthStatus) {
        this.refreshOAuthStatus();
      }
      throw error;
    });
  }

  // Concurrent callers (one per query in a panel) share one request.
  refreshOAuthStatus(): Promise<boolean> {
    this.oauthStatusRequest ??= this.resource<{ signedIn: boolean }>(resourceRoutes.oauthStatus)
      .then(
        (response) => response.signedIn,
        () => false
      )
      .then((signedIn) => {
        this.setOAuthSignedIn(signedIn);
        return signedIn;
      })
      .finally(() => {
        this.oauthStatusRequest = undefined;
      });
    return this.oauthStatusRequest;
  }

  async startOAuthSignIn(): Promise<string> {
    const response = await this.resource<{ authorizeUrl: string }>(resourceRoutes.oauthStart);
    return response.authorizeUrl;
  }

  async signOutOAuth(): Promise<void> {
    await this.resource(resourceRoutes.oauthLogout);
    this.setOAuthSignedIn(false);
  }

  query(request: DataQueryRequest<NominalQuery>): Observable<DataQueryResponse> {
    const response = this.pagedQuery(request).pipe(map((r) => withRunShading(r, request)));
    return this.usesOAuth ? response.pipe(map((r) => this.withSignInLink(request, r))) : response;
  }

  // A method so tests can stub full-page navigation.
  navigate(url: string) {
    window.location.assign(url);
  }

  private withSignInLink(request: DataQueryRequest<NominalQuery>, response: DataQueryResponse): DataQueryResponse {
    const signedOut = (response.errors ?? []).filter((error) => error.status === 401);
    if (signedOut.length === 0) {
      if (!response.errors?.length) {
        try {
          window.sessionStorage.removeItem(SIGN_IN_REDIRECT_KEY);
        } catch {}
      }
      return response;
    }
    const returnTo = window.location.pathname + window.location.search;
    // The nonce makes each link unique, so no cache keyed on the URL can serve one user's redirect to another.
    // The backend ignores it.
    const params = new URLSearchParams({ returnTo, n: crypto.randomUUID() });
    // A browser navigation, not a fetch, so it names the resource URL itself.
    const link = `${config.appSubUrl}/api/datasources/uid/${this.uid}/resources/${resourceRoutes.oauthLogin}?${params}`;
    if (shouldRedirectToLogin(request)) {
      this.navigate(link);
    }
    const notices = signedOut.map((error) =>
      createDataFrame({
        refId: error.refId,
        fields: [],
        meta: { notices: [{ severity: 'warning', text: 'Sign in to Nominal to see this data', link }] },
      })
    );
    return { ...response, data: [...response.data, ...notices] };
  }

  private pagedQuery(request: DataQueryRequest<NominalQuery>): Observable<DataQueryResponse> {
    // Mixed-datasource panels prefix each datasource's requestId; their scroll requests do not, and go
    // through the first query's instance. So a session is keyed by the data source that serves its queries,
    // resolved as the backend query resolves it.
    const mixed = /^mixed-\d+-/;
    const ref = request.targets[0]?.datasource;
    const served = ref ? getDataSourceSrv().getInstanceSettings(ref, request.scopedVars) : undefined;
    const servedUid = (served?.rawRef ?? served)?.uid ?? this.uid;
    const key = `${servedUid}|${request.requestId.replace(mixed, '')}`;
    const explore = request.app === CoreApp.Explore;
    // Explore keeps one requestId per pane for every session, so only its scroll pages, which Grafana marks,
    // continue a session.
    const scroll =
      !explore ||
      request.targets.some((t) => (t as { supportingQueryType?: string }).supportingQueryType === 'infiniteScroll');
    const from = request.range.from.valueOf();
    const to = request.range.to.valueOf();
    const last = sessions.get(key);
    const session: ScrollSession = scroll && last ? last : { from, mixed: false, queries: new Map() };
    session.mixed ||= mixed.test(request.requestId);
    if (session !== last) {
      sessions.delete(key);
    }
    const newer = from > session.from;
    const bound = newer ? from : to;
    // A session continues only a query that is the same once variables and filters are applied. The interval
    // follows each page's range, so it stays out of the comparison.
    const stableVars = Object.fromEntries(
      Object.entries(request.scopedVars ?? {}).filter(([name]) => !['__interval', '__interval_ms'].includes(name))
    );
    const signatures = new Map(
      request.targets.map((t) => [t.refId, querySignature(this.applyTemplateVariables(t, stableVars, request.filters))])
    );
    const current: ScrollSession = {
      ...session,
      queries: new Map([...session.queries].filter(([refId, q]) => q.query === signatures.get(refId))),
    };
    const targets = request.targets.map((target): PageQuery => {
      const q = current.queries.get(target.refId);
      if (session !== last || !q) {
        const hint = missingArgHints.get(`${servedUid}|${signatures.get(target.refId)}`);
        return hint ? { ...target, skipAdHocArgs: hint } : target;
      }
      return {
        ...target,
        scrollId: continuesFrom(current, q, newer, bound)?.id,
        scrollNewer: newer || undefined,
        scrollPage: true,
        skipAdHocArgs: q.missingArgs,
      };
    });
    // A mixed panel's scroll pages can carry another data source's queries, so each query's own auth mode counts.
    const signIn = request.targets.some((t) => {
      const settings = t.datasource && getDataSourceSrv().getInstanceSettings(t.datasource, request.scopedVars);
      return settings ? (settings.jsonData as NominalDataSourceOptions).authMode === 'oauth' : this.usesOAuth;
    });
    return super.query({ ...request, targets, skipQueryCache: request.skipQueryCache || signIn }).pipe(
      map((response) => {
        const repeated = explore && scroll && session.bound === `${newer} ${bound}`;
        session.bound = `${newer} ${bound}`;
        const logs: DataFrame[] = response.data.filter(isLog);
        targets
          .filter((t) => !t.scrollPage)
          .forEach((t) => {
            const frame = logs.find((f) => f.refId === t.refId);
            if (!frame) {
              return;
            }
            const hintKey = `${servedUid}|${signatures.get(t.refId)}`;
            const missing: string[] | undefined = frame.meta?.custom?.missingAdHocArgs;
            missingArgHints.delete(hintKey);
            if (missing?.length) {
              missingArgHints.set(hintKey, missing);
              if (missingArgHints.size > maxHints) {
                missingArgHints.delete(missingArgHints.keys().next().value!);
              }
            }
          });
        // Explore's page merge loses alignment when only some pages carry nanos.
        logs.forEach((frame) =>
          frame.fields.forEach((field) => {
            if (field.type === FieldType.time && !field.nanos) {
              field.nanos = new Array(field.values.length).fill(0);
            }
          })
        );
        // A query that cannot continue from its line on a repeated request lost its last page, or a filter
        // hides it, so the page reads that page again.
        const reread = repeated ? targets.flatMap((t) => (t.scrollId ? [] : [t.refId])) : [];
        // A Compute page that continues from a line holds only lines past it, and maybe that line again.
        const strict = targets.flatMap((t) => (t.scrollId && t.queryType !== QUERY_TYPE_SQL ? [t.refId] : []));
        const held =
          session === last
            ? lastSecond(current, logs, newer, newer ? to : from, Boolean(response.errors?.length), reread, strict)
            : undefined;
        const data = response.data.map((frame: DataFrame) => (held && isLog(frame) ? without(frame, held) : frame));
        // Edges come from the response itself; a merged-in page past its edge would misplace them.
        const merged = data.map((frame: DataFrame) => {
          const page = isLog(frame) && current.queries.get(frame.refId!)?.page;
          return repeated && page ? withLines(frame, page) : frame;
        });
        // Explore drops a whole scroll page when any query in it errors, so that page must not move a session.
        if (!(explore && scroll && response.state === LoadingState.Error)) {
          const logFrames = data.filter(isLog);
          targets.forEach((target) =>
            recordPage(
              session,
              target,
              signatures.get(target.refId)!,
              logFrames.find((f) => f.refId === target.refId),
              explore ? merged.find((f) => isLog(f) && f.refId === target.refId) : undefined
            )
          );
          // Only a session that recorded a log page is kept: requests without logs would evict the sessions of
          // Logs panels that are mid-scroll. Re-inserting moves the session to the end of the map, so the
          // cap evicts the least recently used. A late scroll page of a replaced Explore session puts that
          // session back on purpose: Grafana does not cancel it and shows it over the newer session.
          if (session.queries.size > 0) {
            sessions.delete(key);
            sessions.set(key, session);
            if (sessions.size > maxSessions) {
              sessions.delete(sessions.keys().next().value!);
            }
          }
          // Bounds memory. Sessions are per data source, so one open pane can hold several; 6 covers two panes
          // with several Nominal data sources each.
          const paged = [...sessions.values()].filter((r) => [...r.queries.values()].some((q) => q.page));
          paged.slice(0, -6).forEach((r) => r.queries.forEach((q) => delete q.page));
        }
        return { ...response, data: merged };
      })
    );
  }

  getTagKeys(options?: DataSourceGetTagKeysOptions<NominalQuery>): Promise<GetTagResponse> {
    return this.fetchAdHocOptions(options);
  }

  getTagValues(options: DataSourceGetTagValuesOptions<NominalQuery>): Promise<GetTagResponse> {
    return this.fetchAdHocOptions(options, options.key);
  }

  // The union over the distinct compute sources of the dashboard's queries on this data source, narrowed by the
  // other filters. Log channels have no tags and unresolved sources are skipped. When some sources cannot be
  // searched the others still list, with a warning; when none can, the error is thrown.
  private async fetchAdHocOptions(
    options: DataSourceGetTagKeysOptions<NominalQuery> | undefined,
    key?: string
  ): Promise<GetTagResponse> {
    const expand = (v?: string) =>
      expandTemplateValues(v ?? '')
        .map((value) => value.trim())
        .filter(Boolean);
    const sources = new Map<string, TagSource>();
    for (const q of options?.queries ?? []) {
      if (q.queryType === QUERY_TYPE_SQL || q.queryType === QUERY_TYPE_EVENTS || q.channelDataType === 'log') {
        continue;
      }
      const datasetRids = expand(q.datasetRid);
      // A run alone is a source of its own; with an asset, the asset's tags are a superset.
      const assetRids = expand(q.assetRid);
      const runRids = isAllSelected(q.runRid ?? '') ? [] : expand(q.runRid);
      const scoped = (
        assetRids.length ? assetRids.map((assetRid) => ({ assetRid })) : runRids.map((runRid) => ({ runRid }))
      ).flatMap((source) => expand(q.dataScopeName).map((dataScopeName) => ({ ...source, dataScopeName })));
      const ids: TagSource[] = datasetRids.length ? datasetRids.map((datasetRid) => ({ datasetRid })) : scoped;
      for (const id of ids) {
        if (!Object.values(id).some((v) => v?.includes('$'))) {
          sources.set(JSON.stringify(id), id);
        }
      }
    }
    if (!sources.size) {
      return { data: [] };
    }
    const { values, totalSources, failedSources, error } = await fetchTags(this, {
      sources: [...sources.values()],
      tagFilters: adhocRows(options?.filters),
      ...tagSearchRange(options?.timeRange),
      key,
    });
    const data = values.map((text) => ({ text }));
    return failedSources
      ? {
          data,
          error: { message: `Suggestions are missing from ${failedSources} of ${totalSources} sources: ${error}` },
        }
      : { data };
  }

  getDefaultQuery(_: CoreApp): Partial<NominalQuery> {
    return DEFAULT_QUERY;
  }

  /** Grafana copies a panel's queries through this, for example into Explore, where the dashboard's ad hoc filters
   *  do not reach. They become query rows, so the copy shows the panel's data and the filters can be edited. A row
   *  the panel leaves out stays out of the copy: one its channel type cannot use, or one its last run left out of a
   *  log query because no line had its arg. */
  interpolateVariablesInQueries(
    queries: NominalQuery[],
    scopedVars: ScopedVars,
    filters?: AdHocVariableFilter[]
  ): NominalQuery[] {
    return queries.map((query) => {
      const applied = this.applyTemplateVariables(query, scopedVars, filters);
      const { adHocFilters = [], ...rest } = applied;
      const missing = missingArgHints.get(`${this.uid}|${querySignature(applied)}`) ?? [];
      // Uses the query's saved channel type. The backend checks the channel's current type, which can differ.
      const usable = (row: TagFilter) =>
        ['=', '!='].includes(row.operator) ||
        (isRegexOperator(row.operator) && (!query.channelDataType || query.channelDataType === 'log'));
      const rows = adHocFilters.filter(
        (row) => usable(row) && !(['=', '=~'].includes(row.operator) && missing.includes(row.key))
      );
      return rows.length ? { ...rest, tagFilters: [...(rest.tagFilters ?? []), ...rows] } : rest;
    });
  }

  applyTemplateVariables(query: NominalQuery, scopedVars: ScopedVars, filters?: AdHocVariableFilter[]): PageQuery {
    if (query.queryType === QUERY_TYPE_SQL) {
      return {
        ...query,
        rawSql: getTemplateSrv().replace(query.rawSql || '', scopedVars, sqlInterpolateVariable),
      };
    }

    if (query.queryType === QUERY_TYPE_EVENTS) {
      return {
        ...query,
        assetRids: interpolateRids([query.assetRid || ''], scopedVars),
        // A multi-value variable becomes one label per value.
        eventLabels: query.eventLabels?.flatMap((label) => expandTemplateValues(label, scopedVars)).filter(Boolean),
      };
    }

    const rows = interpolateTagFilters(query.tagFilters ?? [], scopedVars);
    const adHoc = adhocRows(filters, scopedVars);
    // A run variable on All sends no run. With an asset the query reads the whole asset; without one the
    // backend reports the variable.
    const runOnAll = isAllSelected(query.runRid ?? '', scopedVars);
    const templated = (rid?: string) => (rid?.includes('$') ? rid : undefined);
    const templateSources: PageQuery['templateSources'] = {
      assetRid: templated(query.assetRid),
      datasetRid: templated(query.datasetRid),
      runRid: query.assetRid && runOnAll ? undefined : templated(query.runRid),
    };
    return {
      ...query,
      queryText: getTemplateSrv().replace(query.queryText || '', scopedVars),
      assetRid: getTemplateSrv().replace(query.assetRid || '', scopedVars),
      datasetRid: getTemplateSrv().replace(query.datasetRid || '', scopedVars),
      runRid: runOnAll ? undefined : getTemplateSrv().replace(query.runRid || '', scopedVars),
      channel: getTemplateSrv().replace(query.channel || '', scopedVars),
      dataScopeName: getTemplateSrv().replace(query.dataScopeName || '', scopedVars),
      // The RID text before interpolation, so backend errors can name the variable. Always assigned so a copied
      // query with interpolated RIDs drops it.
      templateSources: Object.values(templateSources).some(Boolean) ? templateSources : undefined,
      tagFilters: rows.length ? rows : undefined,
      adHocFilters: adHoc.length ? adHoc : undefined,
      splitByTags: query.splitByTags
        ?.flatMap((key) => expandTemplateValues(key, scopedVars))
        .filter((key) => key.trim()),
      logSearch:
        query.logSearch &&
        (query.logSearchMode === 'regex'
          ? interpolateRegex(query.logSearch, scopedVars)
          : getTemplateSrv().replace(query.logSearch, scopedVars)),
    };
  }

  filterQuery(query: NominalQuery): boolean {
    if (query.hide) {
      return false;
    }

    if (query.queryType === QUERY_TYPE_SQL) {
      return !!query.rawSql?.trim();
    }

    if (query.queryType === QUERY_TYPE_EVENTS) {
      return !!query.assetRid?.trim();
    }

    return !!query.queryText?.trim() || isCompleteComputeQuery(query);
  }

  /** Resolves catalog variable queries. The forms are listed under "Dashboards and template variables" in src/README.md. */
  async metricFindQuery(
    query: string,
    options?: { scopedVars?: ScopedVars; requestId?: string; range?: TimeRange }
  ): Promise<MetricFindValue[]> {
    const trimmedQuery = (query || '').trim();
    const { scopedVars = {}, requestId, range } = options ?? {};

    const channelsMatch = trimmedQuery.match(/^channels\(([^)]*)\)$/i);
    if (channelsMatch) {
      // Only a last argument that uses __searchFilter is search text. Everything between it and the
      // asset is the scope name, so a scope name with commas such as engine,north keeps working.
      const [assetRidPart, ...rest] = channelsMatch[1].split(',');
      const searchTextRaw = rest.length && rest[rest.length - 1].includes('__searchFilter') ? rest.pop()!.trim() : '';
      const assetRidRaw = assetRidPart.trim();
      const dataScopeNameRaw = rest.join(',').trim();
      if (!assetRidRaw) {
        return [];
      }

      const assetRid = getTemplateSrv().replace(assetRidRaw, scopedVars);
      const dataScopeName = dataScopeNameRaw ? getTemplateSrv().replace(dataScopeNameRaw, scopedVars) : '';
      const searchText = interpolateCatalogSearch(searchTextRaw, scopedVars);
      return searchText === undefined ? [] : this.fetchChannelVariables(assetRid, dataScopeName, searchText, requestId);
    }

    const runsMatch = trimmedQuery.match(/^runs(?:\(([^)]*)\))?$/i);
    if (runsMatch) {
      const args = (runsMatch[1] ?? '').split(',').map((arg) => arg.trim());
      const searchTextRaw = args[args.length - 1].includes('__searchFilter') ? args.pop()! : '';
      const searchText = interpolateCatalogSearch(searchTextRaw, scopedVars);
      // A variable on All means every run, as with no argument. One that resolves to nothing names no asset.
      const all = args.some((arg) => isAllSelected(arg, scopedVars));
      const assetRids = all ? [] : interpolateRids(args, scopedVars);
      return searchText === undefined ||
        (!all && args.some(Boolean) && assetRids.length === 0) ||
        assetRids.some((rid) => rid.includes('$'))
        ? []
        : this.fetchRunVariables(assetRids, searchText, scopedVars, requestId);
    }

    const runBoundMatch = trimmedQuery.match(/^run(start|end)\(([^)]*)\)$/i);
    if (runBoundMatch) {
      const args = runBoundMatch[2].split(',').map((arg) => arg.trim());
      const runRids = interpolateRids(args, scopedVars);
      // All has no single start or end, and an unresolved variable names no run.
      const unusable =
        args.some((arg) => isAllSelected(arg, scopedVars)) ||
        runRids.length === 0 ||
        runRids.some((rid) => rid.includes('$'));
      return unusable ? [] : this.fetchRunBoundVariable(runRids, runBoundMatch[1].toLowerCase() as 'start' | 'end');
    }

    const tagMatch = trimmedQuery.match(/^(tagKeys|tagValues)\(([^)]*)\)$/i);
    if (tagMatch) {
      return this.fetchTagVariables(tagMatch[1], tagMatch[2], scopedVars, range, requestId);
    }

    // Handle datascopes query: datascopes(<assetRid>) or datascopes(${asset})
    const datascopesMatch = trimmedQuery.match(/^datascopes\(([^,)]+)\)$/i);
    if (datascopesMatch) {
      const assetRidRaw = datascopesMatch[1].trim();
      // Resolve any template variables in the asset RID
      const assetRid = getTemplateSrv().replace(assetRidRaw, scopedVars);
      return this.fetchDatascopeVariables(assetRid);
    }

    // assets, assets(), assets(<search>), assets:<search>, or empty; the same for datasets.
    const catalogMatch = trimmedQuery.match(/^(assets|datasets)(?:\(([^)]*)\)|:(.*))?$/i);
    if (trimmedQuery && !catalogMatch) {
      return [];
    }
    const searchText = interpolateCatalogSearch((catalogMatch?.[2] ?? catalogMatch?.[3] ?? '').trim(), scopedVars);
    if (searchText === undefined) {
      return [];
    }
    return catalogMatch?.[1].toLowerCase() === 'datasets'
      ? this.fetchDatasetVariables(searchText, requestId)
      : this.postSearchVariable('asset', { searchText, maxResults: 500 }, requestId);
  }

  /**
   * Validates and transforms a backend response into MetricFindValue[].
   * All variable endpoints return the same {text, value} format.
   */
  private validateMetricFindResponse(response: unknown, entityName: string): MetricFindValue[] {
    if (!Array.isArray(response)) {
      throw new Error(`Invalid response: expected array of ${entityName}s`);
    }
    return response.map((item: unknown, index: number) => {
      if (typeof item !== 'object' || item === null) {
        throw new Error(`Invalid ${entityName} at index ${index}: expected object`);
      }
      const obj = item as Record<string, unknown>;
      if (typeof obj.text !== 'string' || typeof obj.value !== 'string') {
        throw new Error(`Invalid ${entityName} at index ${index}: missing text or value`);
      }
      return { text: obj.text, value: obj.value };
    });
  }

  private async postSearchVariable(
    entity: 'asset' | 'channel',
    body: object,
    requestId?: string
  ): Promise<MetricFindValue[]> {
    const route = entity === 'asset' ? resourceRoutes.assets : resourceRoutes.channelVariables;
    let response: unknown;
    try {
      response = await this.resource(route, body, requestId);
    } catch (error) {
      throw variableQueryError(error, `${entity}s`);
    }
    return this.validateMetricFindResponse(response, entity);
  }

  private async fetchDatasetVariables(searchText: string, requestId?: string): Promise<MetricFindValue[]> {
    const result = await searchDatasets(this.uncached, searchText, 500, requestId).catch((error) => {
      throw variableQueryError(error, 'datasets');
    });
    // A list cut short by a failed page can drop the saved value, so fail and let Grafana keep it.
    if (result.partial) {
      throw new Error('Unable to load all Nominal datasets for the variable query.');
    }
    const counts = new Map<string, number>();
    result.datasets.forEach(({ name }) => counts.set(name, (counts.get(name) ?? 0) + 1));
    // Dropdown options show only their text, so datasets that share a name also show their RID.
    return result.datasets.map(({ name, rid }) => ({
      text: counts.get(name)! > 1 ? `${name} (${rid})` : name,
      value: rid,
    }));
  }

  private async fetchRunVariables(
    assetRids: string[],
    searchText: string,
    scopedVars: ScopedVars,
    requestId?: string
  ): Promise<MetricFindValue[]> {
    const runs = await searchRuns(this.uncached, { assetRids, searchText }, requestId).catch((error) => {
      throw variableQueryError(error, 'runs');
    });
    // Variable requests carry no time zone, but on a Scenes dashboard the __timezone macro resolves to it.
    const timeZone = getTemplateSrv().replace('${__timezone}', scopedVars);
    const zone = timeZone === '${__timezone}' ? InternalTimeZones.default : timeZone;
    const labels = runs.map((run) => formatRunLabel(run, zone));
    const counts = new Map<string, number>();
    labels.forEach((label) => counts.set(label, (counts.get(label) ?? 0) + 1));
    // Dropdown options show only their text, so runs that share a label also show their run number.
    return runs.map((run, i) => ({
      text: counts.get(labels[i])! > 1 ? `${labels[i]} #${run.runNumber}` : labels[i],
      value: run.rid,
    }));
  }

  private async fetchRunBoundVariable(runRids: string[], bound: 'start' | 'end'): Promise<MetricFindValue[]> {
    const runs = await fetchRunsByRid(this, runRids).catch((error) => {
      throw variableQueryError(error, 'runs');
    });
    if (runs.length === 0) {
      return [];
    }
    const ends = runs.map((run) => run.endMs ?? Infinity);
    const ms = bound === 'start' ? Math.min(...runs.map((run) => run.startMs)) : Math.max(...ends);
    const value = Number.isFinite(ms) ? String(ms) : 'now';
    return [{ text: value, value }];
  }

  private async fetchDatascopeVariables(assetRid: string): Promise<MetricFindValue[]> {
    // If asset RID contains unresolved variable, return empty
    if (!assetRid || assetRid.includes('$')) {
      return [];
    }
    assertOneRid('datascopes', assetRid);

    let response: unknown;
    try {
      response = await this.resource(resourceRoutes.datascopes, { assetRid: assetRid });
    } catch (error) {
      throw variableQueryError(error, 'data scopes');
    }
    return this.validateMetricFindResponse(response, 'datascope');
  }

  private async fetchChannelVariables(
    assetRid: string,
    dataScopeName: string,
    searchText: string,
    requestId?: string
  ): Promise<MetricFindValue[]> {
    // If asset RID contains unresolved variable, return empty
    if (!assetRid || assetRid.includes('$')) {
      return [];
    }
    // If dataScopeName contains unresolved variable, return empty
    if (dataScopeName && dataScopeName.includes('$')) {
      return [];
    }
    assertOneRid('channels', assetRid);

    return this.postSearchVariable('channel', { assetRid, dataScopeName, searchText }, requestId);
  }

  // The source kind comes from the RID type: a dataset takes no data scope, an asset needs one. The key
  // of tagValues is always the last argument, so a data scope name may contain commas.
  private async fetchTagVariables(
    fn: string,
    rawArgs: string,
    scopedVars: ScopedVars,
    range: TimeRange | undefined,
    requestId?: string
  ): Promise<MetricFindValue[]> {
    const wantValues = fn.toLowerCase() === 'tagvalues';
    const [ridRaw, ...rest] = rawArgs.split(',');
    const resolve = (text: string) => getTemplateSrv().replace(text.trim(), scopedVars);
    const key = wantValues ? resolve(rest.pop() ?? '') : undefined;
    const scope = resolve(rest.join(','));
    const rid = resolve(ridRaw);
    if (!rid || rid.includes('$') || key?.includes('$') || scope.includes('$') || (wantValues && !key)) {
      return [];
    }
    assertOneRid(fn, rid);

    const type = ridType(rid);
    if (type === 'asset' && !rest.length) {
      throw new Error(`${fn}() of an asset needs a data scope.`);
    }
    const ids =
      type === 'dataset'
        ? { datasetRid: rid }
        : type === 'asset' && scope
        ? { assetRid: rid, dataScopeName: scope }
        : undefined;
    if (!ids) {
      return [];
    }
    const search = { sources: [ids], tagFilters: [], ...tagSearchRange(range), key };
    const { values } = await fetchTags(this, search, requestId).catch((error) => {
      throw variableQueryError(error, `tag ${wantValues ? 'values' : 'keys'}`);
    });
    return values.map((value) => ({ text: value, value }));
  }
}
