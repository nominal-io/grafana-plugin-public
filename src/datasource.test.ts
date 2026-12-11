import { DataSource } from './datasource';
import { NominalDataSourceOptions, NominalQuery, isCompleteComputeQuery } from './types';
import {
  CoreApp,
  DataFrame,
  DataFrameType,
  DataQueryRequest,
  DataQueryResponse,
  DataSourceInstanceSettings,
  dateTime,
  FieldType,
  LoadingState,
  TimeRange,
  toDataFrame,
} from '@grafana/data';
import { config, getTemplateSrv, type VariableInterpolation } from '@grafana/runtime';
import { lastValueFrom, of } from 'rxjs';

const mockBackendQuery = jest.fn();
const mockBackendSrv = { post: jest.fn() };

jest.mock('@grafana/runtime', () => ({
  DataSourceWithBackend: class {
    uid: string;
    constructor(settings: { uid: string }) {
      this.uid = settings.uid;
    }
    query(request: unknown) {
      return mockBackendQuery(request);
    }
    postResource(path: string, data: unknown, options: unknown) {
      return mockBackendSrv.post(`/resources/${path}`, data, options);
    }
  },
  getDataSourceSrv: () => ({
    getInstanceSettings: (ref: { uid: string }) => ({
      uid: ref.uid,
      jsonData: { authMode: ref.uid === 'sign-in-uid' ? 'oauth' : undefined },
    }),
  }),
  getTemplateSrv: jest.fn(),
  config: { appSubUrl: '/grafana', bootData: { user: { authenticatedBy: 'password' } } },
}));

type TemplateScopedVars = Record<string, { value?: unknown } | undefined>;

const replaceScopedVariable = (
  input: string,
  scopedVars?: TemplateScopedVars,
  _format?: unknown,
  interpolations?: VariableInterpolation[]
) => {
  return input.replace(/\$(\w+)|\$\{(\w+)\}/g, (match, bareName, bracedName) => {
    const variableName = bareName ?? bracedName;
    const scopedValue = scopedVars?.[variableName]?.value;
    const value = scopedValue === undefined ? match : String(scopedValue);
    interpolations?.push({ match, variableName, value, found: value !== match });
    return value;
  });
};

// Fakes template variables by name. Grafana hands a format function the variable's value; without one, a
// multi-value variable becomes `{a,b}`, or `a,b` for the csv format. Names in allNames are set to All.
const mockVariables = (vars: Record<string, string | string[]>, allNames: string[] = []) => {
  mockTemplateSrv.replace.mockImplementation(
    (text: string, _scopedVars?: unknown, format?: any, interpolations?: VariableInterpolation[]) =>
      text.replace(/\$(\w+)|\$\{(\w+)(?::\w+)?\}/g, (match, bare, braced) => {
        const variableName = bare ?? braced;
        const found = variableName in vars;
        const value = vars[variableName];
        interpolations?.push({ match, variableName, value: found ? [value].flat().join(',') : match, found });
        if (!found) {
          return match;
        }
        if (typeof format === 'function') {
          return format(value);
        }
        return Array.isArray(value) ? (format === 'csv' ? value.join(',') : `{${value.join(',')}}`) : value;
      })
  );
  mockTemplateSrv.getVariables.mockReturnValue(allNames.map((name) => ({ name, current: { value: ['$__all'] } })));
};

const mockTemplateSrv = { replace: jest.fn(replaceScopedVariable), getVariables: jest.fn((): unknown[] => []) };

beforeEach(() => {
  jest.clearAllMocks();
  (getTemplateSrv as jest.Mock).mockReturnValue(mockTemplateSrv);
  mockTemplateSrv.replace.mockImplementation(replaceScopedVariable);
  mockTemplateSrv.getVariables.mockReturnValue([]);
});

function createDataSource(): DataSource {
  const settings = {
    uid: 'test-uid',
    jsonData: {},
  } as DataSourceInstanceSettings<NominalDataSourceOptions>;
  return new DataSource(settings);
}

describe('Explore click-to-filter', () => {
  const ds = createDataSource();
  const row = (key: string, operator: '=' | '!=' | '=~', values: string[]) => ({ key, operator, values });
  const toggle = (type: 'FILTER_FOR' | 'FILTER_OUT', tagFilters: NominalQuery['tagFilters']) =>
    ds.toggleQueryFilter({ refId: 'A', tagFilters }, { type, options: { key: 'rack', value: 'r1' } }).tagFilters;
  const other = row('zone', '=', ['z']);

  it.each([
    ['adds a for row', 'FILTER_FOR', undefined, [row('rack', '=', ['r1'])]],
    ['adds an out row beside other keys', 'FILTER_OUT', [other], [other, row('rack', '!=', ['r1'])]],
    ['flips out to for', 'FILTER_FOR', [row('rack', '!=', ['r1']), other], [other, row('rack', '=', ['r1'])]],
    ['flips for to out', 'FILTER_OUT', [row('rack', '=', ['r1'])], [row('rack', '!=', ['r1'])]],
    ['removes an identical for row', 'FILTER_FOR', [row('rack', '=', ['r1']), other], [other]],
    [
      'keeps an identical out row',
      'FILTER_OUT',
      [row('rack', '!=', ['r1']), other],
      [row('rack', '!=', ['r1']), other],
    ],
    [
      'removes only the identical for row',
      'FILTER_FOR',
      [row('rack', '=', ['r1']), row('rack', '!=', ['r2'])],
      [row('rack', '!=', ['r2'])],
    ],
    [
      'replaces a multi-value row when filtering for',
      'FILTER_FOR',
      [row('rack', '=', ['r1', 'r2'])],
      [row('rack', '=', ['r1'])],
    ],
    [
      'accumulates exclusions',
      'FILTER_OUT',
      [row('rack', '!=', ['r2'])],
      [row('rack', '!=', ['r2']), row('rack', '!=', ['r1'])],
    ],
    [
      'keeps a multi-value row when filtering out',
      'FILTER_OUT',
      [row('rack', '=', ['r1', 'r2'])],
      [row('rack', '=', ['r1', 'r2']), row('rack', '!=', ['r1'])],
    ],
    [
      'keeps a regex row when filtering out',
      'FILTER_OUT',
      [row('rack', '=~', ['r.*'])],
      [row('rack', '=~', ['r.*']), row('rack', '!=', ['r1'])],
    ],
  ] as const)('%s', (_name, type, before, after) => {
    expect(toggle(type, before as NominalQuery['tagFilters'])).toEqual(after);
  });

  it.each([
    ['a SQL query', { queryType: 'sql' as const }, 'rack'],
    ['a hidden key', {}, 'nominal.channel'],
    ['the aggregation label', {}, 'nominal.aggregation'],
  ])('leaves %s unchanged', (_name, extra, key) => {
    const query: NominalQuery = { refId: 'A', ...extra, tagFilters: [other] };
    expect(ds.toggleQueryFilter(query, { type: 'FILTER_FOR', options: { key, value: 'v' } })).toBe(query);
    expect(ds.queryHasFilter({ ...query, tagFilters: [row(key, '=', ['v'])] }, { key, value: 'v' })).toBe(false);
  });

  it('reports only an exact equals row as active', () => {
    const has = (tagFilters: NominalQuery['tagFilters']) =>
      ds.queryHasFilter({ refId: 'A', tagFilters }, { key: 'rack', value: 'r1' });
    expect(has([row('rack', '=', ['r1'])])).toBe(true);
    expect(has([row('rack', '!=', ['r1'])])).toBe(false);
    expect(has([row('rack', '=', ['r1', 'r2'])])).toBe(false);
    expect(has(undefined)).toBe(false);
  });
});

describe('signed-out OAuth queries', () => {
  const assign = jest.spyOn(DataSource.prototype, 'navigate').mockImplementation(() => {});
  const signedOut: DataQueryResponse = { data: [], errors: [{ refId: 'A', status: 401, message: 'sign in to Nominal' }] };
  const signInLink = expect.stringMatching(
    /^\/grafana\/api\/datasources\/uid\/test-uid\/resources\/oauth\/login\?returnTo=%2Fd%2Fabc%3ForgId%3D1&n=[0-9a-f-]+$/
  );

  function query(app: string, response = signedOut): Promise<DataQueryResponse> {
    mockBackendQuery.mockReturnValue(of(response));
    const ds = new DataSource({ uid: 'test-uid', jsonData: { authMode: 'oauth' } } as DataSourceInstanceSettings<NominalDataSourceOptions>);
    const range = { from: dateTime(0), to: dateTime(10), raw: { from: '', to: '' } };
    return lastValueFrom(ds.query({ app, targets: [], range, requestId: 'R1' } as unknown as DataQueryRequest<any>));
  }

  function openPage(search: string) {
    window.history.pushState({}, '', '/d/abc' + search);
  }

  beforeEach(() => {
    window.sessionStorage.clear();
    openPage('?orgId=1');
  });

  it('sends a viewed dashboard through sign-in once and links to it', async () => {
    const response = await query(CoreApp.Dashboard);
    await query(CoreApp.Dashboard);

    expect(assign).toHaveBeenCalledTimes(1);
    expect(assign).toHaveBeenCalledWith(signInLink);
    expect(response.data[0].meta.notices[0].link).toEqual(signInLink);
  });

  it('makes every sign-in link unique', async () => {
    const [first, second] = await Promise.all([query(CoreApp.Explore), query(CoreApp.Explore)]);
    expect(first.data[0].meta.notices[0].link).not.toBe(second.data[0].meta.notices[0].link);
  });

  it('redirects again only after a query has succeeded in the tab', async () => {
    await query(CoreApp.Dashboard);
    await query(CoreApp.Dashboard);
    expect(assign).toHaveBeenCalledTimes(1);

    await query(CoreApp.Dashboard, { data: [] });
    await query(CoreApp.Dashboard);
    expect(assign).toHaveBeenCalledTimes(2);
  });

  it('does not redirect an image render', async () => {
    config.bootData.user.authenticatedBy = 'render';
    try {
      const response = await query(CoreApp.Dashboard);
      expect(assign).not.toHaveBeenCalled();
      expect(response.data[0].meta.notices[0].link).toEqual(signInLink);
    } finally {
      config.bootData.user.authenticatedBy = 'password';
    }
  });

  it('only links to sign-in from Explore, the panel editor and dashboard settings', async () => {
    await query(CoreApp.Explore);
    await query(CoreApp.PanelEditor);
    openPage('?orgId=1&editPanel=2');
    await query(CoreApp.Dashboard);
    openPage('?orgId=1&editview=settings');
    const response = await query(CoreApp.Dashboard);

    expect(assign).not.toHaveBeenCalled();
    expect(response.data[0].meta.notices[0].link).toContain('/oauth/login?returnTo=');
  });

  it('leaves other errors alone', async () => {
    const failed: DataQueryResponse = { data: [], errors: [{ refId: 'A', status: 500, message: 'boom' }] };

    expect(await query(CoreApp.Dashboard, failed)).toEqual(failed);
    expect(assign).not.toHaveBeenCalled();
  });
});

describe("Grafana's query and resource cache", () => {
  const noCache = { headers: { 'X-Cache-Skip': 'true' } };
  const range = { from: dateTime(0), to: dateTime(10), raw: { from: '', to: '' } };
  const newDataSource = (authMode?: string) =>
    new DataSource({
      uid: `cache-${authMode ?? 'api-key'}`,
      jsonData: { authMode },
    } as DataSourceInstanceSettings<NominalDataSourceOptions>);

  it.each([
    ['Nominal sign-in', 'oauth', true],
    ['an API key', undefined, false],
  ])('with %s, queries and resource calls skip the cache: %s', async (_name, authMode, skips) => {
    const ds = newDataSource(authMode);
    mockBackendQuery.mockReturnValue(of({ data: [] }));
    mockBackendSrv.post.mockResolvedValue([]);
    await lastValueFrom(
      ds.query({ app: CoreApp.Dashboard, targets: [{ refId: 'A' }], range, requestId: 'R1' } as unknown as DataQueryRequest<any>)
    );
    await ds.metricFindQuery('datascopes(ri.scout.main.asset.1)');
    expect(mockBackendQuery.mock.calls[0][0].skipQueryCache || false).toBe(skips);
    expect(mockBackendSrv.post.mock.calls[0][2].headers).toEqual(skips ? noCache.headers : undefined);
  });

  // Grafana sends a mixed panel's scroll pages through the first query's instance.
  it.each([
    ['a sign-in query through an API key instance', undefined, ['sign-in-uid'], true],
    ['API key queries through a sign-in instance', 'oauth', ['api-key-uid'], false],
    ['API key and sign-in queries together', undefined, ['api-key-uid', 'sign-in-uid'], true],
  ])('decides the cache skip per query: %s', async (_name, instanceAuthMode, uids, skips) => {
    mockBackendQuery.mockReturnValue(of({ data: [] }));
    const targets = uids.map((uid, i) => ({ refId: `${i}`, datasource: { type: 'nominal', uid } }));
    await lastValueFrom(
      newDataSource(instanceAuthMode).query({ app: CoreApp.Dashboard, targets, range, requestId: 'R1' } as unknown as DataQueryRequest<any>)
    );
    expect(mockBackendQuery.mock.calls[0][0].skipQueryCache || false).toBe(skips);
  });

  it('keeps skipping the cache for a data source once any instance of it used sign-in', async () => {
    const settings = (authMode?: string) =>
      ({ uid: 'cache-switch', jsonData: { authMode } }) as DataSourceInstanceSettings<NominalDataSourceOptions>;
    new DataSource(settings('oauth'));
    const older = new DataSource(settings());
    mockBackendSrv.post.mockResolvedValue([]);
    await older.metricFindQuery('datascopes(ri.scout.main.asset.1)');
    expect(mockBackendSrv.post.mock.calls[0][2].headers).toEqual(noCache.headers);
  });

  it('asks Grafana not to cache the sign-in routes', async () => {
    const ds = newDataSource('oauth');
    mockBackendSrv.post.mockResolvedValue({ signedIn: true, authorizeUrl: 'https://nominal.test' });
    await ds.refreshOAuthStatus();
    await ds.startOAuthSignIn();
    await ds.signOutOAuth();
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(3);
    mockBackendSrv.post.mock.calls.forEach((call) => expect(call[2].headers).toEqual(noCache.headers));
  });

  // Grafana's own error toast is off because each caller shows its own error, or none.
  it.each([
    ['Nominal sign-in', 'oauth', { 'X-Cache-Skip': 'true' }],
    ['an API key', undefined, undefined],
  ])('with %s, resource calls skip the toast, and the cache only with sign-in', async (_name, authMode, headers) => {
    mockBackendSrv.post.mockResolvedValue([]);
    await newDataSource(authMode).resource('runs', { searchText: 'a' }, 'R2');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      '/resources/runs',
      { searchText: 'a' },
      { requestId: 'R2', showErrorAlert: false, headers }
    );
  });

  // The backend ends a sign-in when Nominal rejects its token, so oauth/status then reports signed out.
  it.each([
    ['ends', false],
    ['keeps', true],
  ])('a 401 from a lookup %s the sign-in as oauth/status reports', async (_name, statusAfter) => {
    const ds = newDataSource('oauth');
    let signedIn = true;
    mockBackendSrv.post.mockImplementation(async (url: string) => {
      if (url.endsWith('/oauth/status')) {
        return { signedIn };
      }
      throw { status: 401 };
    });
    await ds.refreshOAuthStatus();
    mockBackendSrv.post.mockClear();
    signedIn = statusAfter;

    await expect(ds.resource('runs')).rejects.toEqual({ status: 401 });
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(ds.getOAuthState().signedIn).toBe(statusAfter);
    expect(mockBackendSrv.post.mock.calls.map(([url]) => url)).toEqual(['/resources/runs', '/resources/oauth/status']);

    // Signing in again counts as a new sign-in, which reloads the editor's failed lookups.
    signedIn = true;
    await ds.refreshOAuthStatus();
    expect(ds.getOAuthState()).toEqual({ signedIn: true, signIns: statusAfter ? 0 : 1 });
  });

  it('a 401 with an API key does not check a sign-in', async () => {
    mockBackendSrv.post.mockRejectedValue({ status: 401 });
    await expect(newDataSource().resource('runs')).rejects.toEqual({ status: 401 });
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(1);
  });
});

describe('resource response cache', () => {
  const posted = () => mockBackendSrv.post.mock.calls.map(([url, body]) => [url.replace('/resources/', ''), body]);
  let ds: DataSource;
  beforeEach(() => {
    ds = new DataSource({ uid: 'cache-uid', jsonData: { authMode: 'oauth' } } as any);
    mockBackendSrv.post.mockImplementation(async (url: string, body: unknown) =>
      url.endsWith('/oauth/status') ? { signedIn: true } : { url, body }
    );
  });

  it('answers repeated lookups, such as reopening a picker or going from panel A to B and back, once each', async () => {
    const channels = { dataSourceRids: ['ri.d'], searchText: '' };
    const first = await ds.resource('channels', channels);
    await ds.resource('assets-by-rid', ['ri.a']);
    await ds.resource('assets-by-rid', ['ri.b']);
    await ds.resource('assets-by-rid', ['ri.a']);
    expect(await ds.resource('channels', channels)).toBe(first);
    expect(posted()).toEqual([
      ['channels', channels],
      ['assets-by-rid', ['ri.a']],
      ['assets-by-rid', ['ri.b']],
    ]);
  });

  it('shares a lookup that is still in flight', async () => {
    await Promise.all([ds.resource('runs', { searchText: 'a' }), ds.resource('runs', { searchText: 'a' })]);
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(1);
  });

  it('looks up again after 60 seconds', async () => {
    const now = jest.spyOn(Date, 'now').mockReturnValue(0);
    await ds.resource('search-assets', { searchText: 'a' });
    now.mockReturnValue(59_999);
    await ds.resource('search-assets', { searchText: 'a' });
    now.mockReturnValue(60_000);
    await ds.resource('search-assets', { searchText: 'a' });
    now.mockRestore();
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(2);
  });

  // Two channel pickers, as in two query rows, each cancel their own superseded requests.
  it('shares a request in flight only when neither call has a request id, and reuses it once it is done', async () => {
    const channels = { dataSourceRids: ['ri.d'], searchText: 'sp' };
    await Promise.all([ds.resource('channels', channels, 'row-A'), ds.resource('channels', channels, 'row-B')]);
    await Promise.all([ds.resource('runs', { searchText: 'a' }), ds.resource('runs', { searchText: 'a' }, 'row-A')]);
    await ds.resource('channels', channels, 'row-C');
    expect(posted().map(([route]) => route)).toEqual(['channels', 'channels', 'runs', 'runs']);
  });

  it.each<[string, string, unknown, () => Promise<unknown>]>([
    ['a failure', 'datasets', { searchText: 'a' }, () => Promise.reject({ status: 500 })],
    [
      'a dataset search that stopped early',
      'datasets',
      { searchText: 'a' },
      async () => ({ datasets: [], partial: true }),
    ],
    ['assets not found by RID', 'assets-by-rid', ['ri.a'], async () => ({})],
    ['datasets not found by RID', 'datasets-by-rid', { rids: ['ri.d'] }, async () => []],
    [
      'a channel not found by exact name',
      'channels',
      { dataSourceRids: ['ri.d'], searchText: 'x', exactMatch: true },
      async () => ({ channels: [] }),
    ],
  ])('does not keep %s', async (_name, route, body, response) => {
    mockBackendSrv.post.mockImplementationOnce(response);
    await ds.resource(route, body).catch(() => undefined);
    await ds.resource(route, body);
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(2);
  });

  it.each([
    ['datasets', { datasets: [], truncated: false, partial: false }],
    ['runs', []],
  ])('sends every %s variable query', async (query, response) => {
    mockBackendSrv.post.mockResolvedValue(response);
    await ds.metricFindQuery(query);
    await ds.metricFindQuery(query);
    expect(posted().map(([route]) => route)).toEqual([query, query]);
  });

  it.each([
    'oauth/status',
    'oauth/start',
    'runs-by-rid',
    'tag-keys',
    'tag-values',
    'assets',
    'channelvariables',
    'datascopes',
  ])('always sends %s', async (route) => {
    await ds.resource(route, { q: 'a' });
    await ds.resource(route, { q: 'a' });
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(2);
  });

  it('forgets every lookup when the sign-in changes', async () => {
    await ds.resource('datasets-by-rid', { rids: ['ri.d'] });
    await ds.refreshOAuthStatus();
    await ds.resource('datasets-by-rid', { rids: ['ri.d'] });
    expect(posted().map(([route]) => route)).toEqual(['datasets-by-rid', 'oauth/status', 'datasets-by-rid']);
  });
});

describe('backend health check routing', () => {
  it('does not override the backend health check with a frontend testDatasource method', () => {
    const ds = createDataSource();

    expect(Object.prototype.hasOwnProperty.call(Object.getPrototypeOf(ds), 'testDatasource')).toBe(false);
  });
});

describe('isCompleteComputeQuery', () => {
  it.each<[string, Partial<NominalQuery>, boolean]>([
    ['dataset and channel', { datasetRid: 'ri.d', channel: 'c' }, true],
    ['asset, scope and channel', { assetRid: 'ri.a', dataScopeName: 's', channel: 'c' }, true],
    ['dataset without channel', { datasetRid: 'ri.d' }, false],
    ['whitespace-only dataset', { datasetRid: ' ', channel: 'c' }, false],
    ['asset without scope', { assetRid: 'ri.a', channel: 'c' }, false],
    ['run alone, scope and channel', { runRid: 'ri.r', dataScopeName: 's', channel: 'c' }, true],
    ['run without scope', { runRid: 'ri.r', channel: 'c' }, false],
    ['whitespace-only run and asset', { runRid: ' ', assetRid: ' ', dataScopeName: 's', channel: 'c' }, false],
    ['empty', {}, false],
  ])('%s', (_name, query, want) => {
    expect(isCompleteComputeQuery(query)).toBe(want);
  });
});

describe('filterQuery', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
  });

  it('skips hidden queries', () => {
    expect(ds.filterQuery({
      refId: 'A',
      hide: true,
      assetRid: 'ri.scout.main.asset.1',
      channel: 'temperature',
      dataScopeName: 'default',
    })).toBe(false);
  });

  it('skips whitespace-only queries', () => {
    expect(ds.filterQuery({
      refId: 'A',
      assetRid: '   ',
      channel: '  ',
      dataScopeName: '\t',
    })).toBe(false);
  });

  it('keeps complete Nominal and legacy queries', () => {
    expect(ds.filterQuery({
      refId: 'A',
      assetRid: 'ri.scout.main.asset.1',
      channel: 'temperature',
      dataScopeName: 'default',
    })).toBe(true);

    expect(ds.filterQuery({
      refId: 'B',
      queryText: 'legacy query',
    })).toBe(true);
  });

  it('accepts SQL queries with text and rejects empty ones', () => {
    expect(ds.filterQuery({ refId: 'A', queryType: 'sql', rawSql: 'SELECT 1' })).toBe(true);
    expect(ds.filterQuery({ refId: 'A', queryType: 'sql', rawSql: '  ' })).toBe(false);
  });
});

describe('applyTemplateVariables', () => {
  it('interpolates raw SQL with SQL quoting', () => {
    const ds = createDataSource();
    mockTemplateSrv.replace.mockImplementation((value: string, _scopedVars?: unknown, format?: any) =>
      value === 'channel IN ($ch)' ? value.replace('$ch', format(['a', 'b'], { multi: true })) : value
    );

    const result = ds.applyTemplateVariables({ refId: 'A', queryType: 'sql', rawSql: 'channel IN ($ch)' }, {});

    expect(result.rawSql).toBe("channel IN ('a','b')");
    expect(mockTemplateSrv.replace).toHaveBeenCalledWith('channel IN ($ch)', {}, expect.any(Function));
  });

  it('keeps builder interpolation unchanged', () => {
    const ds = createDataSource();
    ds.applyTemplateVariables({ refId: 'A', assetRid: '$asset', channel: '$channel', dataScopeName: '$scope' }, {});

    expect(mockTemplateSrv.replace).toHaveBeenCalledWith('$asset', {});
    expect(mockTemplateSrv.replace).toHaveBeenCalledWith('$channel', {});
    expect(mockTemplateSrv.replace).toHaveBeenCalledWith('$scope', {});
  });

  it('replaces the dataset RID', () => {
    mockVariables({ dataset: 'ri.dataset.1' });
    const result = createDataSource().applyTemplateVariables({ refId: 'A', datasetRid: '$dataset', channel: 'c' }, {});
    expect(result.datasetRid).toBe('ri.dataset.1');
  });

  it.each([
    ['replaces the run RID', [], {}, 'ri.scout.main.run.1', 'ri.scout.main.run.1'],
    ['sends no run for a variable set to All with an asset', ['run'], { assetRid: 'ri.a' }, '', undefined],
    [
      'sends no run for a variable set to All without an asset',
      ['run'],
      {},
      '{ri.scout.main.run.1,ri.scout.main.run.2}',
      undefined,
    ],
    [
      'keeps the empty value of a run variable that is not All',
      [],
      { assetRid: 'ri.a' },
      '',
      '',
    ],
  ])('%s', (_, allNames, extra, resolved, want) => {
    mockVariables({ run: resolved }, allNames);
    const result = createDataSource().applyTemplateVariables(
      { refId: 'A', runRid: '$run', channel: 'c', ...extra },
      {}
    );
    expect(result.runRid).toBe(want);
  });
});

describe('tag filter variables', () => {
  const filters = (key: string, ...values: string[]) => [{ key, operator: '=' as const, values }];
  // Grafana hands the formatter an array for a multi-value variable and for All, and the custom all value
  // string when the variable defines one.
  const variables: Record<string, string | string[]> = {
    k: 'k',
    env: ['prod', 'dev,eu'],
    __all: ['a', 'b', 'c'],
    custom: '.*',
    none: [],
    blank: '',
  };

  const notEqual = (key: string, ...values: string[]) => [{ key, operator: '!=' as const, values }];

  it.each([
    ['a multi-value or All variable', filters('$k', '$env'), filters('k', 'prod', 'dev,eu')],
    ['a custom all value', filters('k', '$custom'), filters('k', '.*')],
    ['a variable with no values', filters('k', '$none', 'x'), filters('k', 'x')],
    ['an empty value', filters('k', ''), filters('k', '')],
    ['plain values', filters('k', 'a', 'b'), filters('k', 'a', 'b')],
    ['a row without values', filters('k'), undefined],
    ['= on a variable set to All', filters('k', '$__all'), undefined],
    ['= on a braced variable set to All', filters('k', '${__all:raw}'), undefined],
    ['!= on a variable set to All', notEqual('k', '$__all'), notEqual('k', 'a', 'b', 'c')],
    ['All next to another value', filters('k', '$__all', 'x'), filters('k', 'a', 'b', 'c', 'x')],
    [
      'a regex row as one pattern',
      [{ key: 'k', operator: '=~' as const, values: ['$env'] }],
      [{ key: 'k', operator: '=~', values: ['(prod|dev,eu)'] }],
    ],
    [
      'a regex row with an all value that is a pattern',
      [{ key: 'k', operator: '!~' as const, values: ['$custom'] }],
      [{ key: 'k', operator: '!~', values: ['.*'] }],
    ],
    [
      'regex rows whose pattern variable is empty',
      [
        { key: 'k', operator: '=~' as const, values: ['$none'] },
        { key: 'k', operator: '!~' as const, values: ['$none'] },
      ],
      undefined,
    ],
    ['a key variable with no value', filters('$blank', 'x'), filters('$blank', 'x')],
  ])('resolves %s', (_, tagFilters, want) => {
    mockVariables(variables, ['__all']);
    const result = createDataSource().applyTemplateVariables({ refId: 'A', tagFilters }, {});
    expect(result.tagFilters).toEqual(want);
  });

  it('keeps a row whose All variable a repeated panel set to one value', () => {
    mockTemplateSrv.getVariables.mockReturnValue([{ name: 'env', current: { value: ['$__all'] } }]);
    const result = createDataSource().applyTemplateVariables(
      { refId: 'A', tagFilters: filters('k', '$env') },
      { env: { text: 'prod', value: 'prod' } }
    );
    expect(result.tagFilters).toEqual(filters('k', 'prod'));
  });
});

const DATASET = 'ri.catalog.main.dataset.1';
const ASSET = 'ri.scout.main.asset.1';
const tagRange: TimeRange = { from: dateTime(1000), to: dateTime(2000), raw: { from: 'now-1h', to: 'now' } };
const adhoc = (operator: string, value: string, values?: string[]) => ({ key: 'k', operator, value, values });

describe('ad hoc filters', () => {
  const row = (operator: string, ...values: string[]) => ({ key: 'k', operator, values });

  it.each([
    ['=', adhoc('=', 'a'), [row('=', 'a')]],
    ['!=', adhoc('!=', 'a'), [row('!=', 'a')]],
    ['=|', adhoc('=|', 'a', ['a', 'b']), [row('=', 'a', 'b')]],
    ['!=|', adhoc('!=|', 'a', ['a', 'b']), [row('!=', 'a', 'b')]],
    ['=~', adhoc('=~', 'a.*'), [row('=~', 'a.*')]],
    ['<', adhoc('<', '5'), [row('<', '5')]],
    ['=~ .*', adhoc('=~', '.*'), undefined],
    ['=| with All', adhoc('=|', '$__all', ['$__all']), undefined],
    ['=| with All and a value', adhoc('=|', 'a', ['a', '$__all']), undefined],
    ['!=| with All and a value', adhoc('!=|', 'a', ['a', '$__all']), [row('!=', 'a')]],
    ['!=| with only All', adhoc('!=|', '$__all', ['$__all']), undefined],
    ['the log channel label', { ...adhoc('=', 'a'), key: 'nominal.channel' }, undefined],
    ['the aggregation label', { ...adhoc('=', 'MEAN'), key: 'nominal.aggregation' }, undefined],
    ['another hidden key', { ...adhoc('=', 'a'), key: 'ASSET_RID' }, [{ ...row('=', 'a'), key: 'ASSET_RID' }]],
    ['a variable that resolves to a match-all regex', adhoc('=~', '$pattern'), undefined],
    ['a key variable that resolves to the log channel label', { ...adhoc('=', 'a'), key: '$key' }, undefined],
  ])('handles %s', (_, filter, want) => {
    const vars = { pattern: { value: '.*' }, key: { value: 'nominal.channel' } };
    const result = createDataSource().applyTemplateVariables({ refId: 'A' }, vars, [filter]);
    expect(result.adHocFilters).toEqual(want);
  });

  it('sends ad hoc rows apart from the query rows, including one with the same key', () => {
    const result = createDataSource().applyTemplateVariables({ refId: 'A', tagFilters: [row('=', 'a') as any] }, {}, [
      adhoc('!=', 'b'),
    ]);
    expect(result.tagFilters).toEqual([row('=', 'a')]);
    expect(result.adHocFilters).toEqual([row('!=', 'b')]);
  });

  it('keeps a copied query filtered when it runs without the ad hoc filters, as in Explore', () => {
    const ds = createDataSource();
    const [copy] = ds.interpolateVariablesInQueries([{ refId: 'A', tagFilters: [row('=', 'a') as any] }], {}, [
      adhoc('!=', 'b'),
    ]);
    const result = ds.applyTemplateVariables(copy, {});
    expect(result.tagFilters).toEqual([row('=', 'a'), row('!=', 'b')]);
    expect(result.adHocFilters).toBeUndefined();
  });

  it.each([
    ['a numeric query', 'numeric', [row('!=', 'b')]],
    ['a log query', 'log', [row('!=', 'b'), row('=~', 'a.*')]],
    ['a query of unknown type', undefined, [row('!=', 'b'), row('=~', 'a.*')]],
  ])('copies into %s only the ad hoc rows its channel type can use', (_, channelDataType, want) => {
    const filters = [adhoc('!=', 'b'), adhoc('=~', 'a.*'), adhoc('<', '5')];
    const [copy] = createDataSource().interpolateVariablesInQueries([{ refId: 'A', channelDataType }], {}, filters);
    expect(copy.tagFilters).toEqual(want);
  });
});

describe('tag search without a time range', () => {
  afterEach(() => jest.useRealTimers());

  it('searches the last 30 days for ad hoc keys and a tagKeys() variable query', async () => {
    mockBackendSrv.post.mockResolvedValue({ values: [] });
    const now = Date.UTC(2026, 10, 30);
    jest.useFakeTimers().setSystemTime(now);
    const ds = createDataSource();
    await ds.getTagKeys({ filters: [], queries: [{ refId: 'A', datasetRid: DATASET, channel: 'c' }] });
    await ds.metricFindQuery(`tagKeys(${DATASET})`);
    const from = now - 30 * 24 * 60 * 60 * 1000;
    expect(mockBackendSrv.post.mock.calls.map(([, body]) => [body.from, body.to])).toEqual([
      [from, now],
      [from, now],
    ]);
  });
});

describe('ad hoc filter discovery', () => {
  const datasetQuery = { refId: 'A', datasetRid: DATASET, channel: 'c' };
  const assetQuery = { refId: 'B', assetRid: ASSET, dataScopeName: 'engine', channel: 'c' };
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
    mockBackendSrv.post.mockResolvedValue({ values: ['b', 'a10', 'a2'], totalSources: 2 });
  });

  it('posts every distinct source once and lists the sorted values', async () => {
    const keys = await ds.getTagKeys({
      filters: [],
      timeRange: tagRange,
      queries: [datasetQuery, assetQuery, { ...datasetQuery, refId: 'C' }],
    });
    expect(keys).toEqual({ data: ['a2', 'a10', 'b'].map((text) => ({ text })) });
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(1);
    expect(mockBackendSrv.post.mock.calls[0][1].sources).toEqual([
      { datasetRid: DATASET },
      { assetRid: ASSET, dataScopeName: 'engine' },
    ]);
  });

  it('lists values of the requested key', async () => {
    const values = await ds.getTagValues({ key: 'rack', filters: [], timeRange: tagRange, queries: [assetQuery] });
    expect(values).toEqual({ data: [{ text: 'a2' }, { text: 'a10' }, { text: 'b' }] });
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/tag-values'),
      expect.objectContaining({
        sources: [{ assetRid: ASSET, dataScopeName: 'engine' }],
        key: 'rack',
        from: 1000,
        to: 2000,
      }),
      expect.anything()
    );
  });

  it('lists what it found with a warning when some sources fail', async () => {
    mockBackendSrv.post.mockResolvedValue({ values: ['x'], totalSources: 2, failedSources: 1, error: 'forbidden' });
    await expect(ds.getTagKeys({ filters: [], queries: [datasetQuery, assetQuery] })).resolves.toEqual({
      data: [{ text: 'x' }],
      error: { message: 'Suggestions are missing from 1 of 2 sources: forbidden' },
    });
  });

  it('throws when every source fails', async () => {
    mockBackendSrv.post.mockRejectedValue(new Error('forbidden'));
    await expect(ds.getTagKeys({ filters: [], queries: [datasetQuery, assetQuery] })).rejects.toThrow('forbidden');
  });

  it('posts a run alone as a source, and the asset when both are set', async () => {
    const RUN = 'ri.scout.main.run.1';
    await ds.getTagKeys({
      filters: [],
      queries: [
        { refId: 'A', runRid: RUN, dataScopeName: 'engine', channel: 'c' },
        { ...assetQuery, runRid: RUN },
      ],
    });
    expect(mockBackendSrv.post.mock.calls[0][1].sources).toEqual([
      { runRid: RUN, dataScopeName: 'engine' },
      { assetRid: ASSET, dataScopeName: 'engine' },
    ]);
  });

  it('posts one source per asset and data scope of multi-value variables', async () => {
    mockVariables({ asset: [ASSET, 'ri.scout.main.asset.2'], scope: ['engine,north', 'aft'] });
    await ds.getTagKeys({ filters: [], queries: [{ ...assetQuery, assetRid: '$asset', dataScopeName: '$scope' }] });
    expect(mockBackendSrv.post).toHaveBeenCalledTimes(1);
    expect(mockBackendSrv.post.mock.calls[0][1].sources).toEqual([
      { assetRid: ASSET, dataScopeName: 'engine,north' },
      { assetRid: ASSET, dataScopeName: 'aft' },
      { assetRid: 'ri.scout.main.asset.2', dataScopeName: 'engine,north' },
      { assetRid: 'ri.scout.main.asset.2', dataScopeName: 'aft' },
    ]);
  });

  it.each([
    ['no queries', undefined],
    [
      'only log, SQL and unresolved queries',
      [
        { ...datasetQuery, channelDataType: 'log' },
        { refId: 'D', queryType: 'sql', datasetRid: DATASET },
        { refId: 'E', datasetRid: '$missing' },
        { refId: 'F', assetRid: ASSET },
      ],
    ],
  ])('returns nothing and calls no route for %s', async (_, queries) => {
    await expect(ds.getTagKeys({ filters: [], queries: queries as NominalQuery[] | undefined })).resolves.toEqual({
      data: [],
    });
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it('narrows by the other filters', async () => {
    await ds.getTagKeys({ filters: [adhoc('=|', 'a', ['a', 'b'])], queries: [datasetQuery] });
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.anything(),
      expect.objectContaining({ tagFilters: [{ key: 'k', operator: '=', values: ['a', 'b'] }] }),
      expect.anything()
    );
  });
});

describe('split by variables', () => {
  it('expands a multi-value variable into keys and drops blanks', () => {
    mockVariables({ keys: ['a,b', 'c'] });
    const result = createDataSource().applyTemplateVariables({ refId: 'A', splitByTags: ['$keys', '', ' ', 'd'] }, {});
    expect(result.splitByTags).toEqual(['a,b', 'c', 'd']);
  });
});

describe('log search variables', () => {
  it.each([
    ['contains', '{a,b}'],
    ['regex', '(a|b)'],
  ])('resolves a multi-value variable in %s mode', (logSearchMode, want) => {
    mockVariables({ v: ['a', 'b'] });
    const result = createDataSource().applyTemplateVariables(
      { refId: 'A', logSearch: '$v', logSearchMode: logSearchMode as 'contains' | 'regex' },
      {}
    );
    expect(result.logSearch).toBe(want);
  });
});

describe('event queries', () => {
  it('expands a multi-value asset variable into assetRids', () => {
    const ds = createDataSource();
    mockVariables({ asset: ['ri.a.1', ' ri.a.2', ''] });

    const result = ds.applyTemplateVariables({ refId: 'A', queryType: 'events', assetRid: '${asset}' }, {});

    expect(result.assetRids).toEqual(['ri.a.1', 'ri.a.2']);
  });

  it('expands a multi-value label variable and keeps commas in labels', () => {
    const ds = createDataSource();
    mockVariables({ label: ['a, b', 'c'] });

    const result = ds.applyTemplateVariables({ refId: 'A', queryType: 'events', eventLabels: ['$label', 'x,y'] }, {});

    expect(result.eventLabels).toEqual(['a, b', 'c', 'x,y']);
  });

  it('requires an asset', () => {
    const ds = createDataSource();
    expect(ds.filterQuery({ refId: 'A', queryType: 'events' })).toBe(false);
    expect(ds.filterQuery({ refId: 'A', queryType: 'events', assetRid: ' ' })).toBe(false);
    expect(ds.filterQuery({ refId: 'A', queryType: 'events', assetRid: 'ri.a.1' })).toBe(true);
  });
});

describe('template sources', () => {
  beforeEach(() => {
    mockTemplateSrv.getVariables.mockReturnValue([{ name: 'all', current: { value: ['$__all'] } }]);
  });

  it.each<[Partial<NominalQuery>, object | undefined]>([
    [{ assetRid: 'ri.scout.main.asset.$id' }, { assetRid: 'ri.scout.main.asset.$id' }],
    [{ datasetRid: '$dataset' }, { datasetRid: '$dataset' }],
    [{ runRid: '$run' }, { runRid: '$run' }],
    [{ assetRid: 'ri.scout.main.asset.1', runRid: '$run' }, { runRid: '$run' }],
    [{ assetRid: 'ri.scout.main.asset.1' }, undefined],
    [{ assetRid: 'ri.scout.main.asset.1', runRid: '$all' }, undefined],
    [{ runRid: '$all' }, { runRid: '$all' }],
    [{ queryType: 'sql', rawSql: 'SELECT 1', assetRid: '$asset' }, undefined],
    [{ assetRid: 'ri.scout.main.asset.1', templateSources: { runRid: '$run' } } as Partial<NominalQuery>, undefined],
  ])('names the variable behind %j', (query, want) => {
    const [copy] = createDataSource().interpolateVariablesInQueries([{ refId: 'A', ...query }], {});
    expect((copy as { templateSources?: object }).templateSources).toEqual(want);
  });
});

describe('metricFindQuery routing', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
    mockBackendSrv.post.mockResolvedValue([]);
  });

  it.each([
    ['', '/assets'],
    ['assets', '/assets'],
    ['Assets', '/assets'],
    ['assets()', '/assets'],
    ['ASSETS()', '/assets'],
  ])('query %j calls assets endpoint', async (query, expectedPath) => {
    await ds.metricFindQuery(query);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining(expectedPath),
      expect.objectContaining({ searchText: '' }),
      expect.anything()
    );
  });

  it.each([
    ['assets:rocket', 'rocket'],
    ['assets(rocket)', 'rocket'],
    ['assets( rocket )', 'rocket'],
    ['assets(cost$)', 'cost$'],
  ])('query %j passes search text %j', async (query, expectedSearch) => {
    await ds.metricFindQuery(query);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/assets'),
      expect.objectContaining({ searchText: expectedSearch }),
      expect.anything()
    );
  });

  it.each([
    ['assets($__searchFilter)', '/assets', '$team', {}],
    ['assets:$__searchFilter', '/assets', 'motor', {}],
    [
      'channels(ri.scout.main.asset.1, myScope, $__searchFilter)',
      '/channelvariables',
      'cost$',
      { dataScopeName: 'myScope' },
    ],
    ['channels(ri.scout.main.asset.1, $__searchFilter)', '/channelvariables', '$team', { dataScopeName: '' }],
    ['channels(ri.scout.main.asset.1, ${__searchFilter})', '/channelvariables', 'temp', { dataScopeName: '' }],
  ])('query %j passes typed search text literally to %s', async (query, path, searchText, extra) => {
    await ds.metricFindQuery(query, { scopedVars: { __searchFilter: { text: searchText, value: searchText } } });
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining(path),
      expect.objectContaining({ searchText, ...extra }),
      expect.anything()
    );
  });

  it.each([
    ['datasets', ''],
    ['datasets()', ''],
    ['datasets( )', ''],
    ['datasets(abc)', 'abc'],
    ['datasets:abc', 'abc'],
    ['datasets($var)', 'abc'],
  ])('query %j searches datasets with text %j and maps them to variable values', async (query, searchText) => {
    mockVariables({ var: 'abc' });
    mockBackendSrv.post.mockResolvedValue({ datasets: [{ rid: 'ri.dataset.1', name: 'Flight 1', startMs: 5 }], truncated: false });
    await expect(ds.metricFindQuery(query)).resolves.toEqual([{ text: 'Flight 1', value: 'ri.dataset.1' }]);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/datasets'),
      expect.objectContaining({ searchText, maxResults: 500 }),
      expect.anything()
    );
  });

  it('adds the RID to the text of datasets that share a name', async () => {
    mockBackendSrv.post.mockResolvedValue({
      datasets: [
        { rid: 'ridA', name: 'log.csv' },
        { rid: 'ridB', name: 'log.csv' },
        { rid: 'ridC', name: 'other' },
      ],
      truncated: false,
    });
    await expect(ds.metricFindQuery('datasets')).resolves.toEqual([
      { text: 'log.csv (ridA)', value: 'ridA' },
      { text: 'log.csv (ridB)', value: 'ridB' },
      { text: 'other', value: 'ridC' },
    ]);
  });

  it('fails rather than returning a list cut short by a failed page', async () => {
    mockBackendSrv.post.mockResolvedValue({ datasets: [{ rid: 'ridA', name: 'a' }], truncated: true, partial: true });
    await expect(ds.metricFindQuery('datasets')).rejects.toThrow('Unable to load all Nominal datasets for the variable query.');
  });

  it('query "datasets(abc)" throws a user-safe error when the request fails', async () => {
    mockBackendSrv.post.mockRejectedValue(new Error('secret backend detail'));
    await expect(ds.metricFindQuery('datasets(abc)')).rejects.toThrow(
      'Unable to load Nominal datasets for the variable query.'
    );
  });

  it('query "datasets(abc)" shows the message of a request the plugin rejected', async () => {
    mockBackendSrv.post.mockRejectedValue({ status: 400, data: { error: 'Datasets need an https Nominal API base URL' } });
    await expect(ds.metricFindQuery('datasets(abc)')).rejects.toThrow('Datasets need an https Nominal API base URL');
  });

  it('query "datascopes(ri.scout.main.asset.1)" calls datascopes endpoint', async () => {
    await ds.metricFindQuery('datascopes(ri.scout.main.asset.1)');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/datascopes'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.1' }),
      expect.anything()
    );
  });

  it('query "channels(ri.scout.main.asset.1)" calls channelvariables endpoint', async () => {
    await ds.metricFindQuery('channels(ri.scout.main.asset.1)');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.1', dataScopeName: '' }),
      expect.anything()
    );
  });

  it('query "channels(ri.scout.main.asset.1, myScope)" passes dataScopeName', async () => {
    await ds.metricFindQuery('channels(ri.scout.main.asset.1, myScope)');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.1', dataScopeName: 'myScope' }),
      expect.anything()
    );
  });

  it.each([
    ['channels(ri.scout.main.asset.1, engine, north)', 'engine, north', ''],
    ['channels(ri.scout.main.asset.1, engine,north, $__searchFilter)', 'engine,north', 'temp'],
    ['channels(ri.scout.main.asset.1, , $__searchFilter)', '', 'temp'],
  ])('query %j reads everything before a $__searchFilter argument as the scope name', async (query, dataScopeName, searchText) => {
    await ds.metricFindQuery(query, { scopedVars: { __searchFilter: { text: 'temp', value: 'temp' } } });
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.1', dataScopeName, searchText }),
      expect.anything()
    );
  });

  it.each(['channels()', 'channels(, myScope)'])(
    'invalid channels query %j returns empty without calling backend',
    async (query) => {
      expect(await ds.metricFindQuery(query)).toEqual([]);
      expect(mockBackendSrv.post).not.toHaveBeenCalled();
    }
  );

  it('unknown query returns empty array without calling backend', async () => {
    const result = await ds.metricFindQuery('somethingElse');
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });
});

describe('metricFindQuery template variable resolution', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
    mockBackendSrv.post.mockResolvedValue([]);
  });

  it('resolves template variable in datascopes query', async () => {
    mockVariables({ asset: 'ri.scout.main.asset.resolved' });
    await ds.metricFindQuery('datascopes(${asset})');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/datascopes'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.resolved' }),
      expect.anything()
    );
  });

  it('resolves template variables in channels query', async () => {
    mockVariables({ asset: 'ri.scout.main.asset.resolved', scope: 'myScope' });
    await ds.metricFindQuery('channels(${asset}, ${scope})');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.resolved', dataScopeName: 'myScope' }),
      expect.anything()
    );
  });

  it('uses scoped variables when resolving chained variable queries', async () => {
    await ds.metricFindQuery('channels(${asset}, ${scope})', {
      scopedVars: {
        asset: { text: 'Asset 1', value: 'ri.scout.main.asset.scoped' },
        scope: { text: 'Primary', value: 'primary' },
      },
    });

    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({ assetRid: 'ri.scout.main.asset.scoped', dataScopeName: 'primary' }),
      expect.anything()
    );
  });

  it('keeps a scope variable whose value contains a comma as one scope name', async () => {
    await ds.metricFindQuery('channels(${asset}, ${scope}, $__searchFilter)', {
      scopedVars: {
        asset: { text: 'Asset 1', value: 'ri.scout.main.asset.scoped' },
        scope: { text: 'Engine north', value: 'engine,north' },
        __searchFilter: { text: 'temp', value: 'temp' },
      },
    });

    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/channelvariables'),
      expect.objectContaining({
        assetRid: 'ri.scout.main.asset.scoped',
        dataScopeName: 'engine,north',
        searchText: 'temp',
      }),
      expect.anything()
    );
  });
});

describe('metricFindQuery unresolved variable short-circuits', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
  });

  it('datascopes with unresolved $var returns empty without backend call', async () => {
    const result = await ds.metricFindQuery('datascopes($asset)');
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it('channels with unresolved assetRid returns empty without backend call', async () => {
    const result = await ds.metricFindQuery('channels($asset)');
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it.each(['channels($dataset)', 'datascopes($dataset)'])(
    '%s with a multi-value variable names the value count without a backend call',
    async (query) => {
      mockVariables({ dataset: ['ri.catalog.main.dataset.a', 'ri.catalog.main.dataset.b'] });
      await expect(ds.metricFindQuery(query)).rejects.toThrow('needs one asset or dataset, but its variable has 2 values.');
      expect(mockBackendSrv.post).not.toHaveBeenCalled();
    }
  );

  it('channels with unresolved dataScopeName returns empty without backend call', async () => {
    const result = await ds.metricFindQuery('channels(ri.scout.main.asset.1, $scope)');
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it('channels with unresolved search text returns empty without backend call', async () => {
    const result = await ds.metricFindQuery('channels(ri.scout.main.asset.1, myScope, $__searchFilter-$search)', {
      scopedVars: { __searchFilter: { text: 'temp', value: 'temp' } },
    });
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it('assets with unresolved search text returns empty without backend call', async () => {
    const result = await ds.metricFindQuery('assets:$__searchFilter-$search', {
      scopedVars: { __searchFilter: { text: 'cost$', value: 'cost$' } },
    });
    expect(result).toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });
});

describe('metricFindQuery tag variables', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
    mockBackendSrv.post.mockResolvedValue({ values: ['b', 'a'] });
  });

  it.each([
    [`tagKeys(${DATASET})`, '/tag-keys', { sources: [{ datasetRid: DATASET }] }],
    [`tagKeys(${ASSET}, engine)`, '/tag-keys', { sources: [{ assetRid: ASSET, dataScopeName: 'engine' }] }],
    [`TagKeys(${ASSET}, engine,north)`, '/tag-keys', { sources: [{ assetRid: ASSET, dataScopeName: 'engine,north' }] }],
    [`tagValues(${DATASET}, system_id)`, '/tag-values', { sources: [{ datasetRid: DATASET }], key: 'system_id' }],
    [
      `tagValues(${ASSET}, engine, system_id)`,
      '/tag-values',
      { sources: [{ assetRid: ASSET, dataScopeName: 'engine' }], key: 'system_id' },
    ],
    ['tagValues($ds, $key)', '/tag-values', { sources: [{ datasetRid: DATASET }], key: 'system_id' }],
  ])('query %j posts to %s with the right source', async (query, path, expected) => {
    mockVariables({ ds: DATASET, key: 'system_id' });
    await expect(ds.metricFindQuery(query, { range: tagRange })).resolves.toEqual([
      { text: 'a', value: 'a' },
      { text: 'b', value: 'b' },
    ]);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining(path),
      expect.objectContaining({ ...expected, tagFilters: [], from: 1000, to: 2000 }),
      expect.anything()
    );
  });

  it.each([
    ['an unresolved source', 'tagKeys($missing)'],
    ['an unresolved key', `tagValues(${DATASET}, $missing)`],
    ['an unresolved scope', `tagKeys(${ASSET}, $missing)`],
    ['an empty scope', `tagKeys(${ASSET}, )`],
    ['a missing key', `tagValues(${DATASET})`],
    ['text that is not a RID', 'tagKeys(abc)'],
  ])('returns no options without a request for %s', async (_name, query) => {
    await expect(ds.metricFindQuery(query, { range: tagRange })).resolves.toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it.each([
    ['tagKeys', `tagKeys(${ASSET})`],
    ['tagValues', `tagValues(${ASSET}, system_id)`],
  ])('throws for %s of an asset with no data scope', async (_fn, query) => {
    await expect(ds.metricFindQuery(query, { range: tagRange })).rejects.toThrow('of an asset needs a data scope');
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it.each(['tagKeys', 'tagValues'])('rejects a multi-value source in %s', async (fn) => {
    mockVariables({ ds: `${DATASET},${DATASET}` });
    await expect(ds.metricFindQuery(`${fn}($ds, k)`, { range: tagRange })).rejects.toThrow(
      `${fn}() needs one asset or dataset`
    );
  });

  it('throws a user-safe error when the request fails', async () => {
    mockBackendSrv.post.mockRejectedValue(new Error('secret backend detail'));
    await expect(ds.metricFindQuery(`tagKeys(${DATASET})`, { range: tagRange })).rejects.toThrow(
      'Unable to load Nominal tag keys for the variable query.'
    );
  });
});

describe('metricFindQuery run variables', () => {
  const RUN_A = 'ri.scout.main.run.a';
  const RUN_B = 'ri.scout.main.run.b';
  const runItem = (rid: string, startMs: number, endMs?: number) => ({
    rid,
    title: `Run ${rid.slice(-1)}`,
    runNumber: 1,
    startMs,
    endMs,
    assetRids: [ASSET],
  });
  const runs = [runItem(RUN_A, Date.UTC(2026, 0, 2, 3, 4), 2000), runItem(RUN_B, 500, 9000)];
  const openRun = runItem(RUN_B, 500);
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
    mockBackendSrv.post.mockResolvedValue(runs);
  });

  it.each([
    ['runs()', {}, { assetRids: [], searchText: '' }],
    ['runs', {}, { assetRids: [], searchText: '' }],
    ['RUNS(a1)', {}, { assetRids: ['a1'], searchText: '' }],
    ['runs(a1, a2)', {}, { assetRids: ['a1', 'a2'], searchText: '' }],
    ['runs($asset)', { asset: 'a1,a2' }, { assetRids: ['a1', 'a2'], searchText: '' }],
    ['runs($__searchFilter)', { __searchFilter: 'fly' }, { assetRids: [], searchText: 'fly' }],
    ['runs(a1, ${__searchFilter})', { __searchFilter: 'fly' }, { assetRids: ['a1'], searchText: 'fly' }],
  ])('query %j searches runs and labels them in the dashboard time zone', async (query, vars, body) => {
    mockVariables({ __timezone: 'utc', ...vars });
    await expect(ds.metricFindQuery(query)).resolves.toEqual([
      { text: 'Run a · 2026-01-02 03:04', value: RUN_A },
      { text: 'Run b · 1970-01-01 00:00', value: RUN_B },
    ]);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(expect.stringContaining('/runs'), body, expect.anything());
  });

  it('adds the run number to runs that share a label', async () => {
    const start = Date.UTC(2026, 0, 2, 3, 4);
    mockBackendSrv.post.mockResolvedValue([
      { ...runItem(RUN_A, start), title: 'Same', runNumber: 1 },
      { ...runItem(RUN_B, start + 1000), title: 'Same', runNumber: 2 },
    ]);
    mockVariables({ __timezone: 'utc' });
    await expect(ds.metricFindQuery('runs()')).resolves.toEqual([
      { text: 'Same · 2026-01-02 03:04 #1', value: RUN_A },
      { text: 'Same · 2026-01-02 03:04 #2', value: RUN_B },
    ]);
  });

  it('lists every run when the asset variable is on All', async () => {
    mockVariables({ asset: ['a1', 'a2'] }, ['asset']);
    await ds.metricFindQuery('runs($asset)');
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.anything(),
      { assetRids: [], searchText: '' },
      expect.anything()
    );
  });

  it.each([['runs($missing)'], ['runs(a1, $__searchFilter-$missing)'], ['runs($asset)']])(
    'returns no options without a request for %s',
    async (query) => {
      mockVariables({ __searchFilter: 'fly', asset: '' });
      await expect(ds.metricFindQuery(query)).resolves.toEqual([]);
      expect(mockBackendSrv.post).not.toHaveBeenCalled();
    }
  );

  it.each([
    ['runstart', [runs[0], runs[1]], 500],
    ['runend', [runs[0], runs[1]], 9000],
    ['runstart', [runs[0]], Date.UTC(2026, 0, 2, 3, 4)],
    ['runend', [runs[0]], 2000],
    ['runend', [runs[0], openRun], 'now'],
    ['runstart', [openRun], 500],
  ])('%s over %j returns %s', async (fn, found, expected) => {
    mockBackendSrv.post.mockResolvedValue(found);
    mockVariables({ run: `${RUN_A},${RUN_B}` });
    await expect(ds.metricFindQuery(`${fn}($run)`)).resolves.toEqual([
      { text: String(expected), value: String(expected) },
    ]);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(
      expect.stringContaining('/runs-by-rid'),
      { rids: [RUN_A, RUN_B] },
      expect.anything()
    );
  });

  it('takes literal run RIDs', async () => {
    await ds.metricFindQuery(`runstart(${RUN_A}, ${RUN_B})`);
    expect(mockBackendSrv.post).toHaveBeenCalledWith(expect.anything(), { rids: [RUN_A, RUN_B] }, expect.anything());
  });

  it.each([
    ['the variable is on All', 'runstart($run)', ['run']],
    ['the variable is unresolved', 'runend($missing)', []],
    ['no run is named', 'runstart()', []],
  ])('returns nothing without a request when %s', async (_name, query, allNames) => {
    mockVariables({ run: `${RUN_A},${RUN_B}` }, allNames);
    await expect(ds.metricFindQuery(query)).resolves.toEqual([]);
    expect(mockBackendSrv.post).not.toHaveBeenCalled();
  });

  it('returns nothing when no run is found', async () => {
    mockBackendSrv.post.mockResolvedValue([]);
    await expect(ds.metricFindQuery(`runend(${RUN_A})`)).resolves.toEqual([]);
  });

  it.each(['runs()', `runstart(${RUN_A})`])(
    'query %j throws a user-safe error when the request fails',
    async (query) => {
      mockBackendSrv.post.mockRejectedValue(new Error('secret backend detail'));
      await expect(ds.metricFindQuery(query)).rejects.toThrow('Unable to load Nominal runs for the variable query.');
    }
  );
});

describe('validateMetricFindResponse', () => {
  let ds: DataSource;

  beforeEach(() => {
    ds = createDataSource();
  });

  it('transforms valid response', async () => {
    mockBackendSrv.post.mockResolvedValue([
      { text: 'Asset 1', value: 'rid-1' },
      { text: 'Asset 2', value: 'rid-2' },
    ]);
    const result = await ds.metricFindQuery('assets');
    expect(result).toEqual([
      { text: 'Asset 1', value: 'rid-1' },
      { text: 'Asset 2', value: 'rid-2' },
    ]);
  });

  it('throws on non-array response', async () => {
    mockBackendSrv.post.mockResolvedValue({ not: 'an array' });
    await expect(ds.metricFindQuery('assets')).rejects.toThrow('expected array');
  });

  it('throws on item missing text field', async () => {
    mockBackendSrv.post.mockResolvedValue([{ value: 'rid-1' }]);
    await expect(ds.metricFindQuery('assets')).rejects.toThrow('missing text or value');
  });

  it('throws a user-safe error when the variable request fails', async () => {
    mockBackendSrv.post.mockRejectedValue(new Error('secret backend detail'));

    await expect(ds.metricFindQuery('assets')).rejects.toThrow('Unable to load Nominal assets');
  });

  it.each([
    ['assets', 'assets'],
    ['channels', 'channels(ri.scout.main.asset.1, myScope)'],
    ['data scopes', 'datascopes(ri.scout.main.asset.1)'],
  ])('passes a cancelled %s request through and shows the backend message for a 400', async (_name, query) => {
    const cancelled = { cancelled: true };
    mockBackendSrv.post.mockRejectedValueOnce(cancelled);
    await expect(ds.metricFindQuery(query)).rejects.toBe(cancelled);

    mockBackendSrv.post.mockRejectedValueOnce({ status: 400, data: { error: 'Asset is not valid.' } });
    await expect(ds.metricFindQuery(query)).rejects.toThrow('Asset is not valid.');
  });
});

describe('annotations', () => {
  it('runs annotation targets as SQL tables', () => {
    const ds = createDataSource();
    const prepare = ds.annotations!.prepareQuery!;

    expect(prepare({ enable: true, name: 'a', iconColor: 'red', target: { refId: 'Anno', rawSql: 'SELECT 1' } })).toEqual({
      refId: 'Anno',
      rawSql: 'SELECT 1',
      queryType: 'sql',
      format: 'table',
    });
    expect(
      prepare({ enable: true, name: 'a', iconColor: 'red', target: { refId: 'Anno', rawSql: 'SELECT 1', format: 'timeseries' } })
    ).toMatchObject({ format: 'table' });
  });

  it.each([
    ['empty target', { refId: 'Anno' }, { refId: 'Anno', queryType: 'events' }],
    ['missing target', undefined, { refId: 'Anno', queryType: 'events' }],
    ['explicit sql without text', { refId: 'Anno', queryType: 'sql' }, { refId: 'Anno', queryType: 'sql', format: 'table' }],
    ['rawSql without queryType', { refId: 'Anno', rawSql: 'SELECT 1' }, { refId: 'Anno', rawSql: 'SELECT 1', queryType: 'sql', format: 'table' }],
    [
      'events with leftover rawSql',
      { refId: 'Anno', queryType: 'events', rawSql: 'SELECT 1' },
      { refId: 'Anno', queryType: 'events', rawSql: 'SELECT 1' },
    ],
    ['whitespace rawSql', { refId: 'Anno', rawSql: '  ' }, { refId: 'Anno', rawSql: '  ', queryType: 'events' }],
    [
      'saved events target',
      { refId: 'Anno', queryType: 'events', assetRid: '${asset}', eventTypes: ['FLAG'] },
      { refId: 'Anno', queryType: 'events', assetRid: '${asset}', eventTypes: ['FLAG'] },
    ],
  ] as const)('prepares %s', (_name, target, expected) => {
    const prepare = createDataSource().annotations!.prepareQuery!;
    expect(prepare({ enable: true, name: 'a', iconColor: 'red', target: target as any })).toEqual(expected);
  });
});

describe('query', () => {
  const range = (from: number, to: number) => ({ from: dateTime(from), to: dateTime(to), raw: { from: '', to: '' } });
  const frame = (type: DataFrameType, nanos?: number[]) =>
    toDataFrame({
      meta: { type },
      fields: [
        { name: 'timestamp', type: FieldType.time, values: [1, 2], nanos },
        { name: 'body', type: FieldType.string, values: ['a', 'b'] },
      ],
    });

  it.each([
    ['pads a log frame without nanos', DataFrameType.LogLines, undefined, [0, 0]],
    ['keeps nanos a log frame already has', DataFrameType.LogLines, [5, 7], [5, 7]],
    ['leaves other frames alone', DataFrameType.TimeSeriesMulti, undefined, undefined],
  ])('%s', async (_, type, nanos, want) => {
    const response: DataQueryResponse = { data: [frame(type, nanos)], key: 'k' };
    mockBackendQuery.mockReturnValue(of(response));
    const result = await lastValueFrom(createDataSource().query({ targets: [], range: range(0, 10), requestId: 'SQR1' } as unknown as DataQueryRequest<any>));
    expect(result.data[0].fields[0].nanos).toEqual(want);
    expect(result.key).toBe('k');
  });

  describe('shades time outside the run', () => {
    const runFrame = (refId: string, rid: string, startMs: number, endMs?: number, missed?: boolean) =>
      toDataFrame({
        refId,
        meta: { custom: { runWindow: { rid, title: rid, startMs, endMs, missed } } },
        fields: [{ name: 'time', type: FieldType.time, values: [] }],
      });
    const run = async (
      data: DataFrame[],
      from: number,
      to: number,
      extra: Record<string, unknown> = {},
      errors?: Array<{ message: string }>
    ) => {
      mockBackendQuery.mockReturnValue(of({ data, errors }));
      const request = { targets: [], range: range(from, to), requestId: 'SQR1', panelPluginId: 'timeseries', ...extra };
      const { data: out } = await lastValueFrom(createDataSource().query(request as unknown as DataQueryRequest<any>));
      const values = (name: string, field: string) =>
        out
          .filter((f: DataFrame) => f.name === name)
          .map((f: DataFrame) => f.fields.find((x) => x.name === field)?.values);
      return {
        out,
        starts: values('outside-run', 'time')[0] ?? [],
        ends: values('outside-run', 'timeEnd')[0] ?? [],
        windows: values('Run window', 'time'),
      };
    };
    const hit = runFrame('A', 'r1', 100, 200);
    const miss = runFrame('A', 'r1', 1000, 2000, true);
    const open = runFrame('A', 'r1', 100);
    const plain = toDataFrame({ refId: 'A', fields: [{ name: 'time', type: FieldType.time, values: [1] }] });

    it.each([
      ['both sides of a run inside the range', [hit], 0, 300, [0, 200], [100, 300]],
      ['the side past a partial overlap', [hit], 150, 300, [200], [300]],
      ['the whole range on a full miss', [miss], 0, 300, [0], [300]],
      ['nothing right of an open run', [open], 0, 300, [0], [100]],
    ])('shades %s', async (_, frames, from, to, starts, ends) => {
      const result = await run(frames, from, to);
      expect({ starts: result.starts, ends: result.ends }).toEqual({ starts, ends });
      expect(result.out[1].meta?.dataTopic).toBe('annotations');
      expect(result.out[1].refId).toBe('A');
    });

    it.each([
      ['a full miss on a time series panel', [miss], {}, [[1000, 2000]], undefined],
      [
        'two missed runs as one spanning frame',
        [miss, runFrame('B', 'r2', 3000, 4000, true)],
        {},
        [[1000, 4000]],
        undefined,
      ],
      ['a panel that is not a time series', [miss], { panelPluginId: 'table' }, [], undefined],
      ['a Mixed sub-request', [miss], { requestId: 'mixed-1-SQR1' }, [], undefined],
      ['a query whose run overlaps the range', [miss, hit], {}, [], undefined],
      ['a query without a run', [miss, plain], {}, [], undefined],
      ['a response with an error', [miss], {}, [], [{ message: 'x' }]],
    ])('Run window on %s', async (_, frames, extra, want, errors) => {
      const { out, windows } = await run(frames, 0, 300, extra, errors);
      expect(windows).toEqual(want);
      expect(out.some((f: DataFrame) => f.name === 'outside-run')).toBe(true);
    });

    it('adds one region and one Run window for two queries on the same run', async () => {
      const { out, windows } = await run([miss, runFrame('B', 'r1', 1000, 2000, true)], 0, 300);
      expect(out.filter((f) => f.name === 'outside-run')).toHaveLength(1);
      expect(windows).toHaveLength(1);
    });

    it('leaves a logs panel and queries without a run alone', async () => {
      expect((await run([miss], 0, 300, { panelPluginId: 'logs' })).out).toEqual([miss]);
      expect((await run([plain], 0, 300)).out).toEqual([plain]);
    });
  });

  describe('continues a log page from its edge line', () => {
    // The scroll sessions live in module state, so each test loads a fresh module.
    let createDataSource: (uid?: string) => DataSource;
    beforeEach(() => {
      jest.isolateModules(() => {
        const { DataSource: Fresh } = require('./datasource');
        createDataSource = (uid = 'test-uid') => new Fresh({ uid, jsonData: {} });
      });
    });
    const sql = { refId: 'A', queryType: 'sql', format: 'logs', rawSql: 'SELECT 1' };
    const computeTarget = (refId: string, channel = refId) => ({
      refId,
      queryType: 'compute',
      assetRid: 'ri.asset',
      channel,
      channelDataType: 'log',
    });
    const logPage = (values: number[], nanos: number[], ids: string[], refId = 'A') =>
      toDataFrame({
        refId,
        meta: { type: DataFrameType.LogLines },
        fields: [
          { name: 'timestamp', type: FieldType.time, values, nanos },
          { name: 'id', type: FieldType.string, values: ids },
        ],
      });
    // A page whose newest line is at 3000 ms plus 7 ns and oldest at 2000 ms plus 345 ns.
    const page = logPage([3000, 2000], [7, 345], ['newest', 'oldest']);
    // Pages older and newer than page.
    const olderPage = logPage([1500, 1000], [0, 9], ['older newest', 'older oldest']);
    const newerPage = logPage([4000, 3500], [11, 0], ['newer newest', 'newer oldest']);
    // scroll sends a request whose response is the given frames and returns where the first query's
    // page continues from.
    const scroll = async (ds: DataSource, request: object, data: DataFrame[] = [page], failure?: object) => {
      mockBackendQuery.mockReturnValue(of({ data, ...failure }));
      const response = await lastValueFrom(
        ds.query({
          app: 'dashboard',
          requestId: 'SQR1',
          targets: [sql],
          ...request,
        } as unknown as DataQueryRequest<any>)
      );
      const { scrollId, scrollNewer, scrollPage } = mockBackendQuery.mock.calls.at(-1)[0].targets[0];
      return Object.assign({ scrollId, scrollNewer, scrollPage }, { response });
    };
    const continues = async (...args: Parameters<typeof scroll>) => {
      const { scrollId, scrollNewer } = await scroll(...args);
      return { scrollId, scrollNewer };
    };
    it('sends the ad hoc args the last first page found missing on the next refresh', async () => {
      const ds = createDataSource();
      const first = toDataFrame({ ...page, meta: { ...page.meta, custom: { missingAdHocArgs: ['vehicle'] } } });
      const refresh = (requestId: string, data: DataFrame[]) =>
        scroll(ds, { requestId, targets: [computeTarget('A')], range: range(0, 5000) }, data);
      await refresh('SQR1', [first]);
      await refresh('SQR2', [page]);
      expect(mockBackendQuery.mock.calls.at(-1)[0].targets[0].skipAdHocArgs).toEqual(['vehicle']);
      await refresh('SQR3', [page]);
      expect(mockBackendQuery.mock.calls.at(-1)[0].targets[0].skipAdHocArgs).toBeUndefined();
    });

    it('leaves out of an Explore copy the ad hoc rows the panel left out', async () => {
      const ds = createDataSource();
      const engine = (operator: string, value: string) => ({ ...adhoc(operator, value), key: 'engine' });
      const filters = [engine('=', 'left'), engine('!=', 'right'), adhoc('=', 'a')];
      const copy = () => ds.interpolateVariablesInQueries([computeTarget('A') as NominalQuery], {}, filters)[0];
      const run = (requestId: string, data: DataFrame[]) =>
        scroll(ds, { requestId, targets: [computeTarget('A')], range: range(0, 5000), filters }, data);
      const applied = [
        { key: 'engine', operator: '!=', values: ['right'] },
        { key: 'k', operator: '=', values: ['a'] },
      ];
      await run('SQR1', [toDataFrame({ ...page, meta: { ...page.meta, custom: { missingAdHocArgs: ['engine'] } } })]);
      expect(copy().tagFilters).toEqual(applied);
      expect(copy()).not.toHaveProperty('adHocFilters');
      // A later run found lines with the arg, so the panel applies the row and the copy keeps it.
      await run('SQR2', [page]);
      expect(copy().tagFilters).toEqual([{ key: 'engine', operator: '=', values: ['left'] }, ...applied]);
    });

    it('sends the ad hoc args its first page found missing on later pages', async () => {
      const ds = createDataSource();
      const first = toDataFrame({ ...page, meta: { ...page.meta, custom: { missingAdHocArgs: ['vehicle'] } } });
      await scroll(ds, { targets: [computeTarget('A')], range: range(0, 5000) }, [first]);
      await scroll(ds, { targets: [computeTarget('A')], range: range(0, 2000) }, [olderPage]);
      expect(mockBackendQuery.mock.calls.at(-1)[0].targets[0].skipAdHocArgs).toEqual(['vehicle']);
      expect(mockBackendQuery.mock.calls.at(-2)[0].targets[0].skipAdHocArgs).toBeUndefined();
    });

    const none = { scrollId: undefined, scrollNewer: undefined };
    const older = (scrollId: string) => ({ scrollId, scrollNewer: undefined });
    const newer = (scrollId?: string) => ({ scrollId, scrollNewer: true });
    const explore = { ...sql, supportingQueryType: 'infiniteScroll' };
    const inExplore = (request: object) => ({ app: 'explore', requestId: 'explore_a', ...request });

    it.each([
      ['the same run', undefined, older('oldest')],
      ['another run', 'ri.scout.main.run.2', none],
    ])('continues a scroll session for %s', async (_, runRid, want) => {
      const ds = createDataSource();
      const target = { ...computeTarget('A'), runRid: 'ri.scout.main.run.1' };
      await scroll(ds, { targets: [target], range: range(0, 5000) });
      expect(
        await continues(ds, { targets: [{ ...target, ...(runRid && { runRid }) }], range: range(0, 2000) })
      ).toEqual(want);
    });

    it.each([
      ['the next older page', { range: range(0, 2000) }, older('oldest')],
      ['an older page whose bound is past the line', { range: range(0, 1500) }, older('oldest')],
      // The first page set the bound, so the lines between are hidden ones the session has read.
      ['an older page whose bound is short of the line', { range: range(0, 2500) }, older('oldest')],
      ['the next newer page', { range: range(3000, 9000) }, newer('newest')],
      ['a newer page whose bound is past the line', { range: range(3500, 9000) }, newer('newest')],
      ['changed SQL', { targets: [{ ...sql, rawSql: 'SELECT 2' }], range: range(0, 2000) }, none],
      ['a refreshed dashboard', { range: range(0, 2000), requestId: 'SQR2' }, none],
      ['a rerun in Explore', inExplore({ range: range(0, 2000) }), none],
      ['another Explore pane', inExplore({ targets: [explore], range: range(0, 2000), requestId: 'explore_b' }), none],
      ['the next page in Explore', inExplore({ targets: [explore], range: range(0, 2000) }), older('oldest')],
    ])('%s', async (_, next, want) => {
      const ds = createDataSource();
      const first = next as { app?: string };
      const start = { range: range(0, 5000) };
      expect(await continues(ds, first.app ? inExplore(start) : start)).toEqual(none);
      expect(await continues(ds, next)).toEqual(want);
    });

    it('marks a page that continues a session even when it has no line to continue from', async () => {
      const ds = createDataSource();
      const start = { range: range(0, 5000) };
      expect((await scroll(ds, start)).scrollPage).toBeUndefined();
      await scroll(ds, { range: range(0, 2000) }, [olderPage]);
      const next = await scroll(ds, { range: range(0, 2500) }, []);
      expect(next).toMatchObject({ scrollId: undefined, scrollPage: true });
    });

    it.each([
      // The bound is between the lines the last page started and ended at, so it came from that page.
      ['a bound from the last page', 'SQR1', range(0, 1500), older('older oldest')],
      // The bound is at the line the last page started from, as when Grafana loses that page.
      ['a bound from an earlier page', 'SQR1', range(0, 2000), none],
      ['a mixed panel', 'mixed-1-SQR1', range(0, 1500), none],
    ])('after two pages, a bound short of the line continues it for %s', async (_, requestId, nextRange, want) => {
      const ds = createDataSource();
      await scroll(ds, { range: range(0, 5000), requestId });
      await scroll(ds, { range: range(0, 2000) }, [olderPage]);
      expect(await continues(ds, { range: nextRange })).toEqual(want);
    });

    it('reads a newer page from the start of its range when it cannot continue from a line', async () => {
      const ds = createDataSource();
      await scroll(ds, { range: range(0, 5000) });
      await scroll(ds, { range: range(3000, 9000) }, [newerPage]);
      expect(await continues(ds, { range: range(3500, 9000) }, [newerPage])).toEqual(newer('newer newest'));
      expect(await continues(ds, { range: range(3000, 9000) })).toEqual(newer());
    });

    it.each([
      [
        'an older page',
        olderPage,
        range(0, 2000),
        range(3000, 9000),
        newer('newest'),
        range(0, 1000),
        older('older oldest'),
      ],
      [
        'a newer page',
        newerPage,
        range(3000, 9000),
        range(0, 2000),
        older('oldest'),
        range(4000, 9000),
        newer('newer newest'),
      ],
    ])('continues from the edges of every page in the session after %s', async (_, next, nextRange, keptRange, kept, movedRange, moved) => {
      const ds = createDataSource();
      await scroll(ds, { range: range(0, 5000) });
      await scroll(ds, { range: nextRange }, [next]);
      // The edge on the other side is still the first page's.
      expect(await continues(ds, { range: keptRange })).toEqual(kept);
      expect(await continues(ds, { range: movedRange })).toEqual(moved);
    });

    it('continues a session through another instance of the data source', async () => {
      await scroll(createDataSource(), { range: range(0, 5000) });
      expect(await continues(createDataSource(), { range: range(0, 2000) })).toEqual(older('oldest'));
    });

    it('continues each query of a request from its own line', async () => {
      const ds = createDataSource();
      const other = { ...sql, refId: 'B', rawSql: 'SELECT 2' };
      const otherPage = logPage([3000, 2500], [8, 111], ['b newest', 'b oldest'], 'B');
      // Query A's oldest line sets the bound, which is before query B's oldest line.
      await scroll(ds, { targets: [sql, other], range: range(0, 5000) }, [page, otherPage]);
      await scroll(ds, { targets: [sql, other], range: range(0, 2000) }, [page, otherPage]);
      const [a, b] = mockBackendQuery.mock.calls.at(-1)[0].targets;
      expect([a.scrollId, b.scrollId]).toEqual(['oldest', 'b oldest']);
    });

    describe('when the effective query changes', () => {
      const templated = { ...sql, rawSql: 'SELECT $v' };
      const withVar = (v: string, request: object = {}) => ({ scopedVars: { v: { value: v } }, ...request });

      const changes: Array<[string, (v: string) => object]> = [
        [
          'a saved filter',
          (v) => ({ targets: [{ ...computeTarget('A'), tagFilters: [{ key: 'k', operator: '=', values: [v] }] }] }),
        ],
        ['a variable in the query', (v) => withVar(v, { targets: [templated] })],
        ['the log search', (v) => ({ targets: [{ ...computeTarget('A'), logSearch: v }] })],
        [
          'an ad hoc filter',
          (v) => ({ targets: [computeTarget('A')], filters: [{ key: 'site', operator: '=', value: v }] }),
        ],
      ];

      it.each(changes)('starts a new session when %s changes between scroll pages', async (_, request) => {
        const ds = createDataSource();
        await scroll(ds, { ...request('a'), range: range(0, 5000) });
        expect(await continues(ds, { ...request('a'), range: range(0, 2000) })).toEqual(older('oldest'));
        expect(await continues(ds, { ...request('b'), range: range(0, 2000) })).toEqual(none);
      });

      it('continues a query whose only change is the interval', async () => {
        const ds = createDataSource();
        const target = { ...sql, rawSql: 'SELECT $__interval' };
        const withInterval = (ms: number, range: object) => ({
          targets: [target],
          range,
          scopedVars: { __interval: { value: `${ms}ms` }, __interval_ms: { value: ms } },
        });
        await scroll(ds, withInterval(1000, range(0, 5000)));
        expect(await continues(ds, withInterval(500, range(0, 2000)))).toEqual(older('oldest'));
      });

      it.each([
        ['lines', [logPage([2000, 1500], [345, 0], ['b oldest', 'b older newest'])], ['b oldest', 'b older newest']],
        ['no lines', [logPage([], [], [])], []],
      ])('does not merge the old page into a repeated bound that returns %s', async (_, retry, want) => {
        const ds = createDataSource();
        const request = (v: string) =>
          inExplore(
            withVar(v, { targets: [{ ...templated, supportingQueryType: 'infiniteScroll' }], range: range(0, 2000) })
          );
        await scroll(ds, inExplore(withVar('a', { targets: [templated], range: range(0, 5000) })));
        await scroll(ds, request('a'), [olderPage]);
        const { response } = await scroll(ds, request('b'), retry);
        expect(response.data[0].fields[1].values).toEqual(want);
      });
    });

    it('moves only the edge a page continued from when lines share a time', async () => {
      const ds = createDataSource();
      // Every line is at 3000 ms plus 7 ns; the service orders them by id. An oldest-first panel loads
      // newer lines, then asks for older ones.
      await scroll(ds, { range: range(0, 5000) }, [logPage([3000, 3000], [7, 7], ['n4', 'n3'])]);
      await scroll(ds, { range: range(3000, 9000) }, [logPage([3000, 3000], [7, 7], ['n6', 'n5'])]);
      expect(await continues(ds, { range: range(0, 3000) })).toEqual(older('n3'));
    });

    it('starts over when Explore reruns the query', async () => {
      const ds = createDataSource();
      await scroll(ds, inExplore({ range: range(0, 5000) }), [olderPage]);
      await scroll(ds, inExplore({ range: range(0, 5000) }));
      expect(await continues(ds, inExplore({ targets: [explore], range: range(0, 2000) }))).toEqual(older('oldest'));
    });

    it.each([
      ['a query error', { state: LoadingState.Error, errors: [{ refId: 'B', message: 'timeout' }] }],
      ['a request error', { state: LoadingState.Error, error: { message: 'Bad Gateway', status: 502 } }],
    ])('keeps the session when Explore drops a scroll page with %s', async (_, failure) => {
      const ds = createDataSource();
      await scroll(ds, inExplore({ range: range(0, 5000) }));
      await scroll(ds, inExplore({ targets: [explore], range: range(0, 2000) }), [olderPage], failure);
      expect(await continues(ds, inExplore({ targets: [explore], range: range(0, 2000) }))).toEqual(older('oldest'));
    });

    it('starts a session from an Explore query whose other query failed', async () => {
      const ds = createDataSource();
      const failed = { state: LoadingState.Error, errors: [{ refId: 'B', message: 'timeout' }] };
      await scroll(ds, inExplore({ range: range(0, 5000) }), [page], failed);
      expect(await continues(ds, inExplore({ targets: [explore], range: range(0, 2000) }))).toEqual(older('oldest'));
    });

    it('sends a scroll page again when Explore repeats its request', async () => {
      const ds = createDataSource();
      await scroll(ds, inExplore({ range: range(0, 5000) }));
      // Explore drops this page when a query of another data source fails, which this one cannot see.
      await scroll(ds, inExplore({ targets: [explore], range: range(0, 2000) }), [olderPage]);
      const retry = logPage([2000, 1500], [345, 0], ['oldest', 'older newest']);
      const { response } = await scroll(ds, inExplore({ targets: [explore], range: range(0, 2000) }), [retry]);
      const [times, ids] = response.data[0].fields;
      expect(ids.values).toEqual(['oldest', 'older newest', 'older oldest']);
      expect(times.nanos).toEqual([345, 0, 9]);
    });

    it.each([
      ['five newer sessions ran', 5, ['oldest', 'older newest', 'older oldest']],
      ['six newer sessions ran', 6, ['oldest', 'older newest']],
    ])('sends a repeated scroll page again only while %s', async (_, sessionCount, want) => {
      const ds = createDataSource();
      await scroll(ds, inExplore({ range: range(0, 5000) }));
      await scroll(ds, inExplore({ targets: [explore], range: range(0, 2000) }), [olderPage]);
      for (const requestId of Array.from({ length: sessionCount }, (_, i) => `explore_${i}`)) {
        await scroll(ds, inExplore({ range: range(0, 5000), requestId }));
      }
      const retry = logPage([2000, 1500], [345, 0], ['oldest', 'older newest']);
      const { response } = await scroll(ds, inExplore({ targets: [explore], range: range(0, 2000) }), [retry]);
      expect(response.data[0].fields[1].values).toEqual(want);
    });

    it('forgets the last session when Explore reruns the query without lines', async () => {
      const ds = createDataSource();
      await scroll(ds, inExplore({ range: range(0, 5000) }));
      await scroll(ds, inExplore({ range: range(0, 5000) }), [logPage([], [], [])]);
      expect(await continues(ds, inExplore({ targets: [explore], range: range(0, 2000) }))).toEqual(none);
    });

    it('continues a Compute log query', async () => {
      const ds = createDataSource();
      const compute = computeTarget('A', 'app.logs');
      await scroll(ds, { targets: [compute], range: range(0, 5000) });
      expect(await continues(ds, { targets: [compute], range: range(0, 2000) })).toEqual(older('oldest'));
      expect(await continues(ds, { targets: [{ ...compute, channel: 'other' }], range: range(0, 2000) })).toEqual(none);
    });

    it('continues a mixed-datasource panel, whose first request has a prefixed requestId', async () => {
      const ds = createDataSource();
      await scroll(ds, { range: range(0, 5000), requestId: 'mixed-1-SQR1' });
      expect(await continues(ds, { range: range(0, 2000) })).toEqual(older('oldest'));
    });

    it("continues a mixed panel's query whose scroll page goes through another data source's instance", async () => {
      const [a, b] = [createDataSource('a'), createDataSource('b')];
      const on = (uid: string, refId: string) => ({ ...sql, refId, datasource: { type: 'nominal', uid } });
      await scroll(a, { range: range(0, 5000), requestId: 'mixed-0-SQR1', targets: [on('a', 'A')] }, [olderPage]);
      await scroll(b, { range: range(0, 5000), requestId: 'mixed-1-SQR1', targets: [on('b', 'B')] }, [
        logPage([3000, 2000], [7, 345], ['newest', 'oldest'], 'B'),
      ]);
      // Grafana sends every scroll page through the first query's instance, and cuts the range at A's line.
      expect(await continues(a, { range: range(0, 1000), targets: [on('b', 'B')] })).toEqual(older('oldest'));
    });

    it('keeps a mid-scroll session while other requests without logs come and go', async () => {
      const ds = createDataSource();
      await scroll(ds, { range: range(0, 5000) });
      for (let i = 0; i < 250; i++) {
        await scroll(ds, { range: range(0, 5000), requestId: `other${i}` }, []);
      }
      expect(await continues(ds, { range: range(0, 2000) })).toEqual(older('oldest'));
    });

    it('keeps the newest sessions and the session in use when Logs panels refresh past the cap', async () => {
      const ds = createDataSource();
      const refresh = (requestId: string) => scroll(ds, { range: range(0, 5000), requestId });
      await refresh('SQR1');
      for (let i = 0; i < 199; i++) {
        await refresh(`other${i}`);
      }
      // A scroll page uses the session, so the next new session evicts other0 instead.
      expect(await continues(ds, { range: range(0, 2000) }, [olderPage])).toEqual(older('oldest'));
      await refresh('newest');
      expect(await continues(ds, { range: range(0, 1000) })).toEqual(older('older oldest'));
      expect(await continues(ds, { range: range(0, 2000), requestId: 'newest' })).toEqual(older('oldest'));
    });

    // Whole scroll sessions: a fake backend serves each query's pages, and a model of Explore's infinite scroll
    // asks for them until every line of every query shows.
    describe('scrolling a whole range in Explore', () => {
      interface Line {
        ms: number;
        nanos: number;
        sid: number;
        id: string;
      }
      interface Query {
        target: { refId: string; [key: string]: unknown };
        compute: boolean;
        lines: Line[];
        size: number;
        // The service's in-memory pager sends the line a page continues from again.
        repeats?: boolean;
      }
      const ns = (l: Line) => l.ms * 1e6 + l.nanos;
      // Newest first; lines that share a time are ordered by service id, highest first.
      const newestFirst = (a: Line, b: Line) => ns(b) - ns(a) || b.sid - a.sid;
      const every = (from: number, to: number, step: number) =>
        Array.from({ length: Math.floor((to - from) / step) + 1 }, (_, i) => [to - i * step]);
      // A line is [ms, nanos, service id].
      const query = (refId: string, kind: 'sql' | 'compute', lines: number[][], size: number): Query => ({
        target:
          kind === 'sql'
            ? { ...sql, refId, rawSql: `SELECT ${refId}` }
            : computeTarget(refId),
        compute: kind === 'compute',
        lines: lines.map(([ms, nanos = 0, sid = 0]) => ({ ms, nanos, sid, id: `${refId}${ms}.${nanos}.${sid}` })),
        size,
      });

      // serve models the backend's page. SQL ends a page at the line it continues from, inclusive and by
      // time only. Compute pages strictly after the line by time and service id, or from the line itself
      // with repeats. Grafana's bound covers its whole millisecond. A page holds the newest lines, or the
      // oldest when asc.
      const serve = (q: Query, from: number, to: number, scrollId?: string, asc = false) => {
        const c = q.lines.find((l) => l.id === scrollId);
        let start = from * 1e6;
        let end = to * 1e6 + 999999;
        const cursor = c && (asc ? ns(c) <= end : ns(c) >= start) ? c : undefined;
        if (cursor) {
          [start, end] = asc ? [ns(cursor), end] : [start, ns(cursor)];
        }
        const past = (l: Line) => (asc ? newestFirst(l, cursor!) : newestFirst(cursor!, l)) < 0;
        const inPage = q.lines
          .filter(
            (l) => ns(l) >= start && ns(l) <= end && !(cursor && q.compute && !past(l) && !(q.repeats && l === cursor))
          )
          .sort(newestFirst);
        const rows = asc ? inPage.slice(-q.size) : inPage.slice(0, q.size);
        return logPage(
          rows.map((l) => l.ms),
          rows.map((l) => l.nanos),
          rows.map((l) => l.id),
          q.target.refId
        );
      };

      // scrollAll loads a first page, then scroll pages bounded by the oldest line shown, until that line is
      // within a second of the range's start, nothing new shows for three requests, or 40 requests. Requests
      // numbered in drops are dropped by Explore because another data source failed. With latch, as with
      // Grafana's default logs list, Explore stops asking once a page adds no line. With asc the panel reads
      // oldest first: pages are bounded by the newest line shown, up to the range's end.
      const scrollAll = async (queries: Query[], { drops = [] as number[], latch = false, asc = false } = {}) => {
        const ds = createDataSource();
        const shown = new Map<string, number>();
        mockBackendQuery.mockImplementation((request) => {
          const { from, to } = request.range;
          const data = request.targets.map((t: any) =>
            serve(queries.find((q) => q.target.refId === t.refId)!, from.valueOf(), to.valueOf(), t.scrollId, asc)
          );
          return of({ data });
        });
        const load = async (n: number, from: number, to: number) => {
          const targets = queries.map((q) => (n > 0 ? { ...q.target, supportingQueryType: 'infiniteScroll' } : q.target));
          const response = await lastValueFrom(ds.query(inExplore({ targets, range: range(from, to) }) as any));
          const before = shown.size;
          if (!drops.includes(n)) {
            response.data.forEach(({ fields: [times, ids] }: DataFrame) =>
              ids.values.forEach((id: string, i: number) => shown.set(id, times.values[i]))
            );
          }
          return shown.size - before;
        };
        await load(0, 0, 60000);
        for (let n = 1, idle = 0; n <= 40 && idle < 3; n++) {
          const bound = asc ? Math.max(...shown.values()) : Math.min(...shown.values());
          if (asc ? 60000 - bound <= 1000 : bound <= 1000) {
            break;
          }
          const added = asc ? await load(n, bound, 60000) : await load(n, 0, bound);
          if (added === 0 && latch && !drops.includes(n)) {
            break;
          }
          idle = added === 0 ? idle + 1 : 0;
        }
        return [...shown.keys()].sort();
      };
      const ids = (queries: Query[]) => queries.flatMap((q) => q.lines.map((l) => l.id)).sort();

      const one = () => [query('A', 'sql', every(2000, 59000, 1000), 5)];
      const two = () => [query('A', 'sql', every(2000, 59000, 1500), 4), query('B', 'sql', every(2500, 59500, 2500), 3)];
      it.each([
        ['one query', one, []],
        ['one query, a page dropped', one, [2]],
        ['one query, a page and its repeat dropped', one, [2, 3]],
        ['two queries', two, []],
        ['two queries, two pages dropped', two, [2, 5]],
        ['two queries, a page dropped twice', two, [2, 3]],
      ])('shows every line of %s', async (_, queries, drops) => {
        const q = queries();
        expect(await scrollAll(q, { drops })).toEqual(ids(q));
      });

      // The sparse query's lines end long before the range does, so the dense query's pages stay newer
      // than its oldest line and Grafana asks with the same bound for many pages.
      it.each([false, true])('shows every line of a sparse and a dense query (latch %s)', async (latch) => {
        const q = [query('S', 'sql', [[59000], [30000]], 5), query('T', 'sql', every(2000, 59500, 1000), 5)];
        expect(await scrollAll(q, { latch })).toEqual(ids(q));
      });

      // Each page stays inside the millisecond Grafana bounds the next with, so Grafana asks with the same
      // bound although it showed the page.
      it.each([false, true])('shows every line of a page inside one millisecond (latch %s)', async (latch) => {
        const dense = [1, 2, 3, 4, 5, 6, 7, 8].map((nanos) => [30000, nanos]);
        const q = [query('D', 'sql', [...dense, [20000], [10000]], 3)];
        expect(await scrollAll(q, { latch })).toEqual(ids(q));
      });

      // C's pages at one time move only by id, so S's line in the range's first second waits for them, and
      // no longer once C has no line past the one its page continues from.
      it.each([
        ['', [], false],
        [', a page dropped', [1], false],
        [' when the service repeats the line a page continues from', [], true],
      ])('shows every Compute line at one time across page edges%s', async (_, drops, repeats) => {
        const tied = [9, 8, 7, 6, 5, 4, 3, 2, 1].map((sid) => [30000, 0, sid]);
        const q = [
          { ...query('C', 'compute', [...tied, [20000], [10000]], 3), repeats },
          query('S', 'sql', [[59000], [31000], [500]], 2),
        ];
        expect(await scrollAll(q, { drops })).toEqual(ids(q));
      });

      // A is sparse and has a line in the range's first second, or last second when asc. B is dense or ends
      // first, so A's lines there wait for it.
      const sparseAndB = (a: number[], b: number[][]) => () => [
        query('A', 'sql', a.map((ms) => [ms]), 2),
        query('B', 'sql', b, 2),
      ];
      const dense = sparseAndB([59000, 30000, 20000, 500], every(2000, 59000, 2000));
      // B's oldest line is older than A's, so B sets the range's bound.
      const bounds = sparseAndB(
        [59000, 30000, 500],
        every(2000, 59000, 1000).filter(([ms]) => ms <= 20000 || ms >= 59000)
      );
      it.each([
        ['A waits for B', dense, []],
        ['A waits for B, the page that holds A back dropped', dense, [2]],
        ['A waits for B, a later page dropped', dense, [5]],
        ['A waits for B, which sets the bound', bounds, []],
        ['A waits for B, which sets the bound, the holding page dropped', bounds, [1]],
        [
          'A waits for B, which sets the bound, B’s last page dropped',
          sparseAndB([59000, 30000, 500], [[59000], [20000], [19000]]),
          [1],
        ],
      ])('shows every line when %s', async (_, queries, drops) => {
        const q = queries();
        expect(await scrollAll(q, { drops })).toEqual(ids(q));
      });

      describe('oldest first', () => {
        const sparseAndDense = () => [
          query('S', 'sql', [[1000], [30000]], 5),
          query('T', 'sql', every(500, 58000, 1000), 5),
        ];
        const holding = sparseAndB([1000, 30000, 40000, 59500], every(1000, 58000, 2000));
        const endsEarly = sparseAndB([1000, 50000, 59500], [[1000], [20000], [30000]]);
        const bSets = sparseAndB(
          [1000, 30000, 59500],
          every(1000, 58000, 1000).filter(([ms]) => ms >= 40000 || ms <= 1000)
        );
        it.each([
          ['a sparse and a dense query', sparseAndDense, [], true],
          ['A waits for B near the range end, the page that holds A back dropped', holding, [2], false],
          ['A waits for B, which sets the bound, the holding page dropped', bSets, [1], false],
          ['the query waited on ends on a repeated bound', endsEarly, [], true],
        ])('shows every line when %s', async (_, queries, drops, latch) => {
          const q = queries();
          expect(await scrollAll(q, { drops, latch, asc: true })).toEqual(ids(q));
        });
      });
    });

    describe('near the edge of the range', () => {
      const lines = (refId: string, times: number[]) =>
        logPage(times, times.map(() => 0), times.map((t) => `${refId}${t}`), refId);
      const targets = [sql, { ...sql, refId: 'B', rawSql: 'SELECT 2' }];
      const shown = (response: DataQueryResponse) => response.data.map((f: DataFrame) => f.fields[1].values);

      it.each([
        ['reaches that second', [39000, 900], ['A39000', 'A900']],
        ['has no more lines', [], []],
      ])('holds back lines in the range’s first second until the other query %s', async (_, aTimes, aShown) => {
        const ds = createDataSource();
        await scroll(ds, { targets, range: range(0, 60000) }, [lines('A', [59000, 50000]), lines('B', [58000, 30000])]);
        const held = await scroll(ds, { targets, range: range(0, 30000) }, [
          lines('A', [49000, 40000]),
          lines('B', [20000, 800, 300]),
        ]);
        expect(shown(held.response)).toEqual([['A49000', 'A40000'], ['B20000']]);
        const { response } = await scroll(ds, { targets, range: range(0, 20000) }, [
          lines('A', aTimes),
          lines('B', [800, 300]),
        ]);
        expect(mockBackendQuery.mock.calls.at(-1)[0].targets[1].scrollId).toBe('B20000');
        expect(shown(response)).toEqual([aShown, ['B800', 'B300']]);
      });

      it('holds back lines in that second when the other query fails, and retries it from its line', async () => {
        const ds = createDataSource();
        await scroll(ds, { targets, range: range(0, 60000) }, [lines('A', [59000, 50000]), lines('B', [58000, 30000])]);
        const failed = { errors: [{ refId: 'B', message: 'timeout' }] };
        const { response } = await scroll(ds, { targets, range: range(0, 30000) }, [lines('A', [20000, 800])], failed);
        expect(shown(response)).toEqual([['A20000']]);
        await scroll(ds, { targets, range: range(0, 20000) }, [lines('A', [800]), lines('B', [25000])]);
        expect(mockBackendQuery.mock.calls.at(-1)[0].targets[1].scrollId).toBe('B30000');
      });

      it('shows lines in that second when the other query fails on every page', async () => {
        const ds = createDataSource();
        const failed = { errors: [{ refId: 'B', message: 'timeout' }] };
        await scroll(ds, { targets, range: range(0, 60000) }, [lines('A', [59000, 50000])], failed);
        const held = await scroll(ds, { targets, range: range(0, 50000) }, [lines('A', [20000, 800])], failed);
        expect(shown(held.response)).toEqual([['A20000']]);
        const { response } = await scroll(ds, { targets, range: range(0, 20000) }, [lines('A', [20000, 800])], failed);
        expect(shown(response)).toEqual([['A20000', 'A800']]);
      });

      describe('when Explore asks for a page again', () => {
        const scrolling = targets.map((t) => ({ ...t, supportingQueryType: 'infiniteScroll' }));
        const page = (to: number) => inExplore({ targets: scrolling, range: range(0, to) });

        // Explore can ask again, with the same bound, for a page it dropped because another data source failed.
        it('holds back lines in the range’s first second again when the page that held them was dropped', async () => {
          const ds = createDataSource();
          await scroll(ds, inExplore({ targets, range: range(0, 60000) }), [
            lines('A', [59000, 30000]),
            lines('B', [59000, 20000]),
          ]);
          await scroll(ds, page(20000), [lines('A', [30000, 500]), lines('B', [20000, 19000])]);
          const { response } = await scroll(ds, page(20000), [lines('A', [30000, 500]), lines('B', [20000, 19000])]);
          expect(mockBackendQuery.mock.calls.at(-1)[0].targets[1].scrollId).toBeUndefined();
          expect(shown(response)).toEqual([['A30000'], ['B20000', 'B19000']]);
        });

        // Every version asks again when a page leaves the oldest line's millisecond unchanged.
        it('shows lines in that second once the other query has no more lines', async () => {
          const ds = createDataSource();
          await scroll(ds, inExplore({ targets, range: range(0, 60000) }), [
            lines('A', [59000, 10000]),
            lines('B', [59000, 40000]),
          ]);
          await scroll(ds, page(10000), [lines('A', [10000, 500]), lines('B', [40000, 30000])]);
          const { response } = await scroll(ds, page(10000), [lines('A', [10000, 500]), lines('B', [30000])]);
          expect(mockBackendQuery.mock.calls.at(-1)[0].targets[1].scrollId).toBe('B30000');
          expect(shown(response)[0]).toEqual(['A10000', 'A500']);
        });
      });

      it('holds back lines in the range’s last second in an oldest-first panel', async () => {
        const ds = createDataSource();
        await scroll(ds, { targets, range: range(0, 60000) }, [lines('A', [10000, 1000]), lines('B', [30000, 2000])]);
        const { response } = await scroll(ds, { targets, range: range(30000, 60000) }, [
          lines('A', [20000, 11000]),
          lines('B', [59500, 40000]),
        ]);
        expect(shown(response)).toEqual([['A20000', 'A11000'], ['B40000']]);
      });

      it('shows a lone query’s lines in that second', async () => {
        const ds = createDataSource();
        await scroll(ds, { range: range(0, 60000) }, [lines('A', [59000, 30000])]);
        const { response } = await scroll(ds, { range: range(0, 30000) }, [lines('A', [20000, 500])]);
        expect(shown(response)).toEqual([['A20000', 'A500']]);
      });
    });
  });
});
