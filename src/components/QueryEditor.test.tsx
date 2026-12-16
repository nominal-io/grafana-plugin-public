import React from 'react';
// eslint-disable-next-line @typescript-eslint/no-deprecated
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { CoreApp, dateTime, makeTimeRange, type TimeRange } from '@grafana/data';
import { QueryEditor } from './QueryEditor';
import { NominalQuery } from '../types';
import { DataSource } from '../datasource';
import { formatRunLabel } from '../utils/api';

const DATASOURCE_URL = '/api/datasources/uid/test/resources';
const ASSET_RID = 'ri.scout.main.asset.abc123';
const LOG_DS_RID = 'ri.logset.main.log-set.xyz';
const ASSET_B_RID = 'ri.scout.main.asset.bbb';
const RUN_ONE_RID = 'ri.scout.main.run.one';
const RUN_TWO_RID = 'ri.scout.main.run.two';
const RUN_OTHER_RID = 'ri.scout.main.run.other';

const ASSET = {
  rid: ASSET_RID,
  title: 'Test Asset',
  labels: [],
  dataScopes: [
    {
      dataScopeName: 'default',
      dataSource: { type: 'logSet', logSet: LOG_DS_RID },
    },
  ],
};

// Component tests install a URL-routing implementation in their describe block.
const post = jest.fn();
const publish = jest.fn();
const partial = jest.fn();
const mockComboboxProps = jest.fn();
const mockMultiComboboxProps = jest.fn();
const lastAggregationProps = () =>
  mockMultiComboboxProps.mock.calls
    .map(([props]) => props)
    .filter((props) => props['data-testid'] === 'aggregation-multi-combobox')
    .at(-1);
// Per-test overrides for template variable resolution. Lets a test simulate a
// dashboard variable changing value mid-session (e.g. $asset resolving to a new RID).
let mockReplaceOverrides: Record<string, string> = {};

jest.mock('@grafana/ui', () => {
  const React = jest.requireActual('react');
  const actual = jest.requireActual('@grafana/ui');
  return {
    ...actual,
    Combobox: (props: Record<string, any>) => {
      mockComboboxProps(props);
      const value =
        typeof props.value === 'object'
          ? props.value?.label ?? props.value?.value ?? ''
          : props.value ?? '';
      return React.createElement('input', {
        'data-testid': props['data-testid'] ?? 'mock-combobox',
        'data-id': props.id ?? '',
        'data-width': props.width ?? '',
        'data-min-width': String(props.minWidth ?? ''),
        'data-max-width': String(props.maxWidth ?? ''),
        'data-loading': String(props.loading ?? false),
        'data-create-custom-value': String(props.createCustomValue ?? false),
        'data-clearable': String(props.isClearable ?? ''),
        placeholder: props.placeholder,
        value,
        onChange: async (event: React.ChangeEvent<HTMLInputElement>) => {
          if (typeof props.options === 'function') {
            await props.options(event.currentTarget.value);
          }
        },
      });
    },
    MultiCombobox: (props: Record<string, any>) => {
      mockMultiComboboxProps(props);
      return React.createElement('input', {
        'data-testid': props['data-testid'] ?? 'mock-multi-combobox',
        'data-width': props.width ?? '',
        'data-min-width': String(props.minWidth ?? ''),
        'data-max-width': String(props.maxWidth ?? ''),
        placeholder: props.placeholder,
        value: Array.isArray(props.value) ? props.value.join(',') : '',
        readOnly: true,
      });
    },
    CodeEditor: jest.requireActual('../test/mockCodeEditor').MockCodeEditor,
  };
});

jest.mock('./NominalSignIn', () => ({
  NominalSignIn: ({ datasource, onSignedIn }: { datasource: any; onSignedIn: () => void }) =>
    datasource.usesOAuth ? (
      <button
        onClick={() => {
          datasource.completeSignIn();
          onSignedIn();
        }}
      >
        Finish Nominal sign-in
      </button>
    ) : null,
}));

const signedOutState = { signedIn: undefined, signIns: 0 };
const oauthStub = { subscribeOAuthState: () => () => {}, getOAuthState: () => signedOutState };

// A data source whose sign-in state is shared by every editor rendered with it.
function makeOAuthDatasource() {
  let state = { signedIn: false as boolean | undefined, signIns: 0 };
  const listeners = new Set<() => void>();
  return {
    url: DATASOURCE_URL,
    usesOAuth: true,
    subscribeOAuthState: (listener: () => void) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    getOAuthState: () => state,
    completeSignIn: () => {
      state = { signedIn: true, signIns: state.signIns + 1 };
      listeners.forEach((listener) => listener());
    },
  } as unknown as DataSource;
}

jest.mock('@grafana/runtime', () => ({
  DataSourceWithBackend: class {},
  getBackendSrv: jest.fn(() => ({ post })),
  getAppEvents: jest.fn(() => ({ publish })),
  locationService: { partial: (...args: unknown[]) => partial(...args) },
  getTemplateSrv: jest.fn(() => ({
    getVariables: () => [
      { name: 'dsvar', label: 'Dataset var' },
      { name: 'allruns', current: { value: ['$__all'] } },
    ],
    replace: (v: string, scopedVars?: Record<string, { value: string }>) => {
      const scoped = scopedVars?.[v.replace(/^\$/, '')];
      if (scoped) {
        return scoped.value;
      }
      if (v in mockReplaceOverrides) {
        return mockReplaceOverrides[v];
      }
      if (v === '$asset') {
        return ASSET_RID;
      }
      if (v === '$run') {
        return RUN_ONE_RID;
      }
      if (v === '$scope') {
        return 'default';
      }
      if (v === '$logChan') {
        return 'app.logs';
      }
      return v;
    },
  })),
}));

beforeEach(() => {
  post.mockReset();
  publish.mockReset();
  mockComboboxProps.mockReset();
  mockMultiComboboxProps.mockReset();
  mockReplaceOverrides = {};
});

afterEach(() => {
  jest.useRealTimers();
  jest.restoreAllMocks();
});

// Returns the most recent props captured for the Combobox rendered with the
// given data-testid. The bare-<input> mock hides the real onChange/value wiring,
// so reaching the captured props is the only way to exercise the QueryEditor-level
// onChange wrappers and value props directly (the Select->Combobox migration boundary).
function latestComboboxProps(testId: string): Record<string, any> | undefined {
  const calls = mockComboboxProps.mock.calls.filter((call) => call[0]?.['data-testid'] === testId);
  return calls.at(-1)?.[0];
}

async function settleEffects(): Promise<void> {
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

const mockDatasource = { url: DATASOURCE_URL, ...oauthStub } as unknown as DataSource;

let current: NominalQuery;
let replaceQuery: (query: NominalQuery) => void;

// Holds the query as Grafana would. merge applies onChange the way the alert rule editor does.
function Host({
  initial,
  app,
  merge = false,
  range,
  onChange,
  onRunQuery = jest.fn(),
}: {
  initial: NominalQuery;
  app?: CoreApp;
  merge?: boolean;
  range?: TimeRange;
  onChange?: jest.Mock;
  onRunQuery?: jest.Mock;
}) {
  const [query, setQuery] = React.useState(initial);
  current = query;
  replaceQuery = setQuery;
  return (
    <QueryEditor
      query={query}
      app={app}
      range={range}
      onChange={(next) => {
        setQuery((prev) => (merge ? { ...prev, ...next } : next));
        onChange?.(next);
      }}
      onRunQuery={onRunQuery}
      datasource={mockDatasource}
    />
  );
}

const requestsTo = (route: string) => post.mock.calls.filter((call) => call[0].endsWith(`/${route}`));
const lastWrite = (onChange: jest.Mock) => onChange.mock.calls.at(-1)![0];

async function renderEditor(initialQuery: NominalQuery, range?: TimeRange) {
  const onChange = jest.fn();
  render(<Host initial={initialQuery} onChange={onChange} range={range} />);
  await settleEffects();
  return onChange;
}

const editor = (query: NominalQuery, props: Partial<React.ComponentProps<typeof QueryEditor>> = {}) => (
  <QueryEditor query={query} onChange={jest.fn()} onRunQuery={jest.fn()} datasource={mockDatasource} {...props} />
);

async function pickOption(testId: string, value: string) {
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  act(() => latestComboboxProps(testId)!.onChange({ value }));
  await settleEffects();
}

async function loadOptions(testId: string, text: string): Promise<unknown[]> {
  let options: unknown[] = [];
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  await act(async () => {
    options = await latestComboboxProps(testId)!.options(text);
  });
  return options;
}

describe('query API selection', () => {
  beforeEach(() => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) { return { [ASSET_RID]: ASSET }; }
      if (url.endsWith('/channels')) { return { channels: [{ name: 'app.logs', dataType: 'log' }] }; }
      return { results: [] };
    });
  });

  it('keeps only the active API fields in the query and restores the other API when switching back', async () => {
    const onChange = jest.fn();
    const compute = { refId: 'A', queryType: 'compute' as const, assetRid: '$asset', channel: 'app.logs', channelDataType: 'log', dataScopeName: 'default', aggregations: ['MAX'], hide: true };
    render(<Host initial={compute} onChange={onChange} />);
    await settleEffects();
    fireEvent.click(screen.getByRole('radio', { name: 'SQL' }));
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', queryType: 'sql', hide: true });
    expect(screen.queryByTestId('asset-combobox')).not.toBeInTheDocument();
    const editor = screen.getByTestId('sql-code-editor').querySelector('textarea')!;
    fireEvent.change(editor, { target: { value: 'SELECT 42' } });
    fireEvent.blur(editor);
    fireEvent.click(screen.getByRole('radio', { name: 'Compute' }));
    await settleEffects();
    expect(onChange).toHaveBeenLastCalledWith(compute);
    fireEvent.click(screen.getByRole('radio', { name: 'SQL' }));
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', queryType: 'sql', rawSql: 'SELECT 42', hide: true });
    expect(screen.getByTestId('sql-code-editor').querySelector('textarea')).toHaveValue('SELECT 42');
  });

  it.each([
    ['a panel', CoreApp.PanelEditor],
    ['Explore', CoreApp.Explore],
    ['the alert rule editor', CoreApp.UnifiedAlerting],
  ])('does not run a saved Compute query on mount in %s', async (_, app) => {
    const onRunQuery = jest.fn();
    const saved: NominalQuery = { refId: 'A', queryType: 'compute', assetRid: ASSET_RID, dataScopeName: 'default', channel: 'app.logs' };
    render(<Host initial={saved} app={app} merge={app === CoreApp.UnifiedAlerting} onRunQuery={onRunQuery} />);
    await settleEffects();
    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('runs a complete Compute query once on switching back from SQL', async () => {
    const onRunQuery = jest.fn();
    render(<Host initial={{ refId: 'A', queryType: 'compute', assetRid: ASSET_RID, dataScopeName: 'default', channel: 'app.logs' }} onRunQuery={onRunQuery} />);
    await settleEffects();
    fireEvent.click(screen.getByRole('radio', { name: 'SQL' }));
    expect(onRunQuery).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('radio', { name: 'Compute' }));
    await settleEffects();
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not run an incomplete Compute query on switching back from SQL', async () => {
    const onRunQuery = jest.fn();
    render(<Host initial={{ refId: 'A', queryType: 'compute', assetRid: ASSET_RID, dataScopeName: 'default' }} onRunQuery={onRunQuery} />);
    await settleEffects();
    fireEvent.click(screen.getByRole('radio', { name: 'SQL' }));
    fireEvent.click(screen.getByRole('radio', { name: 'Compute' }));
    await settleEffects();
    expect(onRunQuery).not.toHaveBeenCalled();
  });

  it('leaves a saved SQL query with Compute fields alone until it is edited, then moves them out', () => {
    const onChange = jest.fn();
    render(<Host initial={{ refId: 'A', queryType: 'sql', rawSql: 'SELECT 1', format: 'table', assetRid: '$asset', channel: 'app.logs' }} onChange={onChange} />);
    expect(screen.getByRole('radio', { name: 'SQL' })).toBeChecked();
    expect(onChange).not.toHaveBeenCalled();
    const editor = screen.getByTestId('sql-code-editor').querySelector('textarea')!;
    fireEvent.change(editor, { target: { value: 'SELECT 2' } });
    fireEvent.blur(editor);
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', queryType: 'sql', rawSql: 'SELECT 2', format: 'table' });
    fireEvent.click(screen.getByRole('radio', { name: 'Compute' }));
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', queryType: 'compute', assetRid: '$asset', channel: 'app.logs' });
  });

  it('restores Compute fields left in a saved SQL query when switching to Compute without editing', () => {
    const onChange = jest.fn();
    render(<Host initial={{ refId: 'A', queryType: 'sql', rawSql: 'SELECT 1', assetRid: '$asset' }} onChange={onChange} />);
    fireEvent.click(screen.getByRole('radio', { name: 'Compute' }));
    expect(onChange).toHaveBeenLastCalledWith({ refId: 'A', queryType: 'compute', assetRid: '$asset' });
  });

  describe('restoring the other API after the query changes', () => {
    const numeric: NominalQuery = { refId: 'A', queryType: 'compute', assetRid: ASSET_RID, dataScopeName: 'default', channel: 'temp', channelDataType: 'numeric' };
    const pick = async (name: 'Compute' | 'SQL') => {
      fireEvent.click(screen.getByRole('radio', { name }));
      await settleEffects();
    };
    const typeSql = (text: string) => {
      const editor = screen.getByTestId('sql-code-editor').querySelector('textarea')!;
      fireEvent.change(editor, { target: { value: text } });
      fireEvent.blur(editor);
    };
    const replace = async (query: NominalQuery) => {
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      act(() => replaceQuery(query));
      await settleEffects();
    };
    const setAggregations = async (values: string[]) => {
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      act(() => lastAggregationProps().onChange(values.map((value) => ({ value }))));
      await settleEffects();
    };
    const withoutUndefined = (query: NominalQuery) => JSON.parse(JSON.stringify(query));

    beforeEach(() => {
      post.mockImplementation(async (url: string) => {
        if (url.endsWith('/assets-by-rid')) { return { [ASSET_RID]: ASSET }; }
        if (url.endsWith('/channels')) { return { channels: [{ name: 'app.logs', dataType: 'log' }, { name: 'temp', dataType: 'numeric' }] }; }
        return { results: [] };
      });
    });

    it.each([
      ['nothing happens in between', true, async () => {}],
      ['the Compute query is edited', true, () => setAggregations(['MIN'])],
      ['the query is hidden', true, () => replace({ ...current, hide: true })],
      ['a different query replaces it', false, () => replace({ refId: 'A', queryType: 'compute', assetRid: 'ri.scout.main.asset.other' })],
      ['a different query replaces it and is then edited', false, async () => {
        await replace({ ...numeric, aggregations: ['MAX'] });
        await setAggregations(['MIN']);
      }],
      ['a different query replaces it and its channel type is inferred', false, () => replace({ ...numeric, channel: '$logChan', channelDataType: undefined })],
    ])('switching back to SQL after %s restores the SQL: %s', async (_, restores, between) => {
      render(<Host initial={numeric} />);
      await settleEffects();
      await pick('SQL');
      typeSql('SELECT x');
      await pick('Compute');
      await between();
      await pick('SQL');
      expect(current.rawSql).toBe(restores ? 'SELECT x' : undefined);
    });

    it.each([
      ['a SQL query', { refId: 'A', queryType: 'sql', rawSql: 'SELECT y' }, 'Compute'],
      ['an empty Compute query', { refId: 'A', queryType: 'compute' }, 'SQL'],
    ] as const)('does not restore fields into %s picked while in SQL', async (_, picked, target) => {
      render(<Host initial={numeric} />);
      await settleEffects();
      await pick('SQL');
      await replace(picked);
      await pick(target);
      expect(withoutUndefined(current)).toEqual({ refId: 'A', queryType: target === 'SQL' ? 'sql' : 'compute' });
    });

    it('moves SQL fields out of a saved Compute query on its first edit and restores them in SQL', async () => {
      render(<Host initial={{ ...numeric, rawSql: 'SELECT 1', format: 'table' }} />);
      await settleEffects();
      await setAggregations(['MIN']);
      expect(current).toEqual({ ...numeric, aggregations: ['MIN'] });
      await pick('SQL');
      expect(current).toMatchObject({ rawSql: 'SELECT 1', format: 'table' });
    });

    it('leaves removed fields out of the query outside the alert rule editor', async () => {
      render(<Host initial={numeric} />);
      await settleEffects();
      await pick('SQL');
      expect(Object.keys(current).sort()).toEqual(['queryType', 'refId']);
    });

    it.each([
      ['a Compute edit', undefined, () => setAggregations(['MIN'])],
      ['a Compute edit in the alert rule editor', CoreApp.UnifiedAlerting, () => setAggregations(['MIN'])],
      ['switching to SQL in the alert rule editor', CoreApp.UnifiedAlerting, () => pick('SQL')],
      ['a SQL edit', undefined, async () => {
        await pick('SQL');
        typeSql('SELECT 1');
      }],
    ])('drops fields that older saved queries hold on %s', async (_, app, edit) => {
      render(<Host initial={{ ...numeric, buckets: 1000, assetInputMethod: 'direct', constant: 6.5 } as NominalQuery} app={app} merge={app !== undefined} />);
      await settleEffects();
      await edit();
      expect(['buckets', 'assetInputMethod', 'constant'].filter((key) => key in withoutUndefined(current))).toEqual([]);
    });

    it('removes the other API fields in the alert rule editor, which merges each change into the stored model', async () => {
      render(<Host initial={numeric} app={CoreApp.UnifiedAlerting} merge />);
      await settleEffects();
      await pick('SQL');
      expect(withoutUndefined(current)).toEqual({ refId: 'A', queryType: 'sql' });
      typeSql('SELECT x');
      await pick('Compute');
      expect(withoutUndefined(current)).toEqual(numeric);
      await pick('SQL');
      expect(withoutUndefined(current)).toEqual({ refId: 'A', queryType: 'sql', rawSql: 'SELECT x' });
    });
  });
});

describe('channel data type inference effect', () => {
  // Per-test overrides for the /channels response routed below.
  let channelsResponse: unknown = { channels: [{ name: 'app.logs', dataType: 'log' }] };
  let channelsShouldReject = false;


  function makeQuery(overrides: Partial<NominalQuery> = {}): NominalQuery {
    return {
      refId: 'A',
      assetRid: ASSET_RID,
      dataScopeName: 'default',
      queryType: 'compute',
      ...overrides,
    } as NominalQuery;
  }

  beforeEach(() => {
    channelsResponse = { channels: [{ name: 'app.logs', dataType: 'log' }] };
    channelsShouldReject = false;
    post.mockImplementation(async (url: string, _body?: unknown) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/channels')) {
        if (channelsShouldReject) {
          throw new Error('simulated /channels failure');
        }
        return channelsResponse;
      }
      return {};
    });
  });

  it('restores a saved legacy direct-mode RID query into the asset combobox', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET] };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });

    // Old dashboards persisted assetInputMethod; the stale JSON key must be
    // ignored and the query must restore through the single Combobox path.
    const legacyQuery = { ...makeQuery({ assetRid: '$asset' }), assetInputMethod: 'direct' } as NominalQuery;

    render(
      <QueryEditor query={legacyQuery} onChange={jest.fn()} onRunQuery={jest.fn()} datasource={mockDatasource} />
    );

    const assetInput = await screen.findByTestId('asset-combobox');
    await waitFor(() => expect(assetInput).toHaveValue('$asset → Test Asset'));
    expect(screen.queryByText('Asset Search')).not.toBeInTheDocument();
    expect(screen.queryByText('Asset RID')).not.toBeInTheDocument();

    await waitFor(() => {
      expect(post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`)).toBe(true);
    });
  });

  it('keeps data scope and channel fields hidden while a saved asset template is unresolved', async () => {
    // $asset has no value yet, so it resolves to itself and the source is not complete.
    mockReplaceOverrides['$asset'] = '$asset';

    render(
      <QueryEditor
        query={makeQuery({ assetRid: '$asset', dataScopeName: '' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const assetInput = await screen.findByTestId('asset-combobox');
    expect(assetInput).toHaveValue('$asset');

    // So the dependent fields never open...
    expect(screen.queryByTestId('data-scope-combobox')).not.toBeInTheDocument();
    expect(screen.queryByTestId('query-editor-channel-aggregation-row')).not.toBeInTheDocument();

    // ...and no by-RID asset fetch is attempted for the unresolved template.
    await settleEffects();
    expect(post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`)).toBe(false);
  });

  it('reloads a saved query that failed while signed out once the user signs in', async () => {
    let signedIn = false;
    post.mockImplementation(async (url: string) => {
      if (!signedIn) {
        throw { status: 401, data: { message: 'sign in to Nominal' } };
      }
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });
    const onRunQuery = jest.fn();
    const otherOnRunQuery = jest.fn();
    const oauthDatasource = makeOAuthDatasource();

    render(
      <>
        <QueryEditor query={makeQuery()} onChange={jest.fn()} onRunQuery={onRunQuery} datasource={oauthDatasource} />
        <QueryEditor query={makeQuery()} onChange={jest.fn()} onRunQuery={otherOnRunQuery} datasource={oauthDatasource} />
      </>
    );
    await settleEffects();
    screen.getAllByTestId('asset-combobox').forEach((combobox) => expect(combobox).not.toHaveValue('Test Asset'));

    signedIn = true;
    fireEvent.click(screen.getAllByText('Finish Nominal sign-in')[0]);

    await waitFor(() =>
      screen.getAllByTestId('asset-combobox').forEach((combobox) => expect(combobox).toHaveValue('Test Asset'))
    );
    expect(onRunQuery).toHaveBeenCalledTimes(1);
    expect(otherOnRunQuery).not.toHaveBeenCalled();
  });

  it('fetches a saved template RID only once on mount (no restore/resolved double fetch)', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET] };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });

    render(
      <QueryEditor
        query={makeQuery({ assetRid: '$asset' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      expect(post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`)).toBe(true);
    });

    await settleEffects();

    const assetFetches = post.mock.calls.filter((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`);
    expect(assetFetches).toHaveLength(1);
  });

  it('refetches the asset when a template variable resolves to a new RID', async () => {
    const ASSET_RID_B = 'ri.scout.main.asset.def456';
    const ASSET_B = { ...ASSET, rid: ASSET_RID_B, title: 'Asset B' };

    post.mockImplementation(async (url: string, body?: unknown) => {
      if (url.endsWith('/assets-by-rid')) {
        const requestedRid = Array.isArray(body) ? body[0] : undefined;
        // Respond with whichever asset was requested so both resolutions succeed.
        if (requestedRid === ASSET_RID_B) {
          return { [ASSET_RID_B]: ASSET_B };
        }
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET] };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });

    const { rerender } = render(
      <QueryEditor
        query={makeQuery({ assetRid: '$asset' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    // First resolution: $asset -> ASSET_RID.
    await waitFor(() => {
      expect(
        post.mock.calls.some(
          (call) => call[0] === `${DATASOURCE_URL}/assets-by-rid` && Array.isArray(call[1]) && call[1][0] === ASSET_RID
        )
      ).toBe(true);
    });

    // Simulate the dashboard variable changing: $asset now resolves to a different RID.
    mockReplaceOverrides['$asset'] = ASSET_RID_B;
    rerender(
      <QueryEditor
        query={makeQuery({ assetRid: '$asset' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    // The query-driven reconcile effect must fire again when the template resolves
    // to a different RID.
    await waitFor(() => {
      expect(
        post.mock.calls.some(
          (call) => call[0] === `${DATASOURCE_URL}/assets-by-rid` && Array.isArray(call[1]) && call[1][0] === ASSET_RID_B
        )
      ).toBe(true);
    });
  });

  it('renders asset and data scope pickers as comboboxes with custom value support', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET] };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });

    render(
      <QueryEditor
        query={makeQuery({ assetRid: ASSET_RID })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const assetInput = await screen.findByTestId('asset-combobox');
    const dataScopeInput = await screen.findByTestId('data-scope-combobox');

    expect(assetInput).toHaveAttribute('data-id', 'nominal-query-asset-picker');
    expect(dataScopeInput).toHaveAttribute('data-id', 'nominal-query-data-scope-picker');
    expect(assetInput).toHaveAttribute('data-create-custom-value', 'true');
    expect(dataScopeInput).toHaveAttribute('data-create-custom-value', 'true');
    expect(assetInput).toHaveAttribute('data-clearable', 'true');
    expect(dataScopeInput).toHaveAttribute('data-clearable', 'false');
  });

  it('renders asset and data scope controls in a separate row from channel controls', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const dataScopePicker = await screen.findByTestId('data-scope-combobox');
    const channelPicker = await screen.findByTestId('channel-combobox');

    const assetScopeRow = screen.getByTestId('query-editor-asset-scope-row');
    const channelAggregationRow = screen.getByTestId('query-editor-channel-aggregation-row');

    expect(assetScopeRow).toContainElement(dataScopePicker);
    expect(assetScopeRow).not.toContainElement(channelPicker);
    expect(channelAggregationRow).toContainElement(channelPicker);
    expect(channelAggregationRow).not.toContainElement(dataScopePicker);
  });

  it('publishes a Grafana alert when channel option loading fails', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET] };
      }
      if (url.endsWith('/channels')) {
        throw new Error('simulated channel failure');
      }
      return {};
    });

    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      expect(post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`)).toBe(true);
    });

    await screen.findByTestId('channel-combobox');
    const lastProps = mockComboboxProps.mock.calls.at(-1)?.[0];
    await act(async () => {
      await lastProps.options('temperature');
    });

    await waitFor(() => {
      expect(publish).toHaveBeenCalledWith(
        expect.objectContaining({
          payload: ['Unable to load Nominal channels', 'Check the selected source and data source configuration.'],
        })
      );
    });
  });

  it.each([
    ['numeric', true],
    ['log', false],
  ])('shows Split by on a %s channel: %s', async (channelDataType, shown) => {
    render(editor(makeQuery({ channel: 'chan', channelDataType })));
    await screen.findByTestId('channel-combobox');
    fireEvent.click(screen.getByRole('button', { name: channelDataType === 'log' ? 'Args' : 'Tags' }));
    expect(screen.queryByText('Split by') !== null).toBe(shown);
  });

  it('renders channel and aggregation pickers with autosizing bounds', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const channelInput = await screen.findByTestId('channel-combobox');
    const aggregationInput = await screen.findByTestId('aggregation-multi-combobox');

    expect(channelInput).toHaveAttribute('data-id', 'nominal-query-channel-picker');
    expect(channelInput).toHaveAttribute('data-width', 'auto');
    expect(channelInput).toHaveAttribute('data-min-width', '30');
    expect(channelInput).toHaveAttribute('data-max-width', '100');
    expect(aggregationInput).toHaveAttribute('data-width', 'auto');
    expect(aggregationInput).toHaveAttribute('data-min-width', '40');
    expect(aggregationInput).toHaveAttribute('data-max-width', '100');

    const lastProps = mockComboboxProps.mock.calls.at(-1)?.[0];
    expect(typeof lastProps.options).toBe('function');
    expect(lastProps.createCustomValue).toBe(true);
    expect(lastProps.isClearable).toBe(false);

    const lastMultiProps = lastAggregationProps();
    expect(lastMultiProps.value).toEqual(['MEAN']);
  });

  it('uses the combobox async options loader to search channels with typed text', async () => {
    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const input = await screen.findByTestId('channel-combobox');
    fireEvent.change(input, { target: { value: 'long.temperature.channel' } });

    await waitFor(() => {
      expect(post).toHaveBeenCalledWith(
        `${DATASOURCE_URL}/channels`,
        expect.objectContaining({
          dataSourceRids: [LOG_DS_RID],
          searchText: 'long.temperature.channel',
        }),
        { requestId: expect.stringMatching(/^nominal-channel-options-\d+$/) }
      );
    });
  });

  it('calls /channels and emits channelDataType when channel is a template variable', async () => {
    const onChange = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({ channel: '$logChan' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      expect(
        post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/channels`)
      ).toBe(true);
    });

    const channelsCall = post.mock.calls.find(
      (call) => call[0] === `${DATASOURCE_URL}/channels`
    )!;
    expect(channelsCall[1]).toEqual({
      dataSourceRids: [LOG_DS_RID],
      searchText: 'app.logs',
      exactMatch: true,
    });

    await waitFor(() => {
      expect(onChange).toHaveBeenCalledWith(
        expect.objectContaining({ channelDataType: 'log' })
      );
    });
  });

  it('keeps the struct field of a templated channel when the variable picks another type', async () => {
    const onChange = jest.fn();
    render(
      <QueryEditor
        query={makeQuery({ channel: '$logChan', structFieldPath: 'meta.site', structFieldType: 'string' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );
    await waitFor(() => {
      expect(onChange).toHaveBeenCalledWith(
        expect.objectContaining({ channelDataType: 'log', structFieldPath: 'meta.site', structFieldType: 'string' })
      );
    });
  });

  it('skips /channels when channelDataType is already set for a direct channel', async () => {
    const onChange = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      expect(
        post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/assets-by-rid`)
      ).toBe(true);
    });

    await settleEffects();

    const channelsCalls = post.mock.calls.filter(
      (call) => call[0] === `${DATASOURCE_URL}/channels`
    );
    expect(channelsCalls).toHaveLength(0);
  });

  it('does not crash or emit channelDataType when /channels fetch fails', async () => {
    channelsShouldReject = true;
    const onChange = jest.fn();
    const warnSpy = jest.spyOn(console, 'warn').mockImplementation(() => {});

    render(
      <QueryEditor
        query={makeQuery({ channel: '$logChan' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      expect(
        post.mock.calls.some((call) => call[0] === `${DATASOURCE_URL}/channels`)
      ).toBe(true);
    });

    await settleEffects();

    const channelTypeUpdates = onChange.mock.calls.filter(
      (call) => call[0]?.channelDataType !== undefined
    );
    expect(channelTypeUpdates).toHaveLength(0);
    expect(warnSpy).not.toHaveBeenCalled();
  });

  // The bare-<input> mock's onChange only invokes the async options loader, never
  // props.onChange. These tests reach the captured props to exercise the selection
  // wrappers in QueryEditor.tsx (the destructuring that changed in the Combobox
  // migration: `selection.value` for asset/scope, `toChannelOption(selection)` for
  // channel). A mis-wired or mis-destructured handler is invisible to every other
  // test layer, so cover it here.
  it('wires the asset picker onChange to selectAsset with the option value', async () => {
    const ASSET_RID_B = 'ri.scout.main.asset.def456';
    const ASSET_B = { ...ASSET, rid: ASSET_RID_B, title: 'Asset B' };
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET, ASSET_B] };
      }
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID_B]: ASSET_B };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });
    const onChange = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({ assetRid: ASSET_RID })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await screen.findByTestId('asset-combobox');
    const props = latestComboboxProps('asset-combobox');
    expect(props).toBeDefined();

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      props!.onChange({ value: ASSET_RID_B, label: 'Asset B' });
    });

    expect(onChange).toHaveBeenCalledWith(expect.objectContaining({ assetRid: ASSET_RID_B }));
  });

  it('wires the data scope picker onChange to selectDataScope with the option value', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });
    const onChange = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({ assetRid: ASSET_RID, dataScopeName: 'default' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    const props = (await waitFor(() => {
      const captured = latestComboboxProps('data-scope-combobox');
      expect(captured).toBeDefined();
      return captured;
    }))!;

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      props.onChange({ value: 'secondary', label: 'Secondary scope' });
    });

    expect(onChange).toHaveBeenCalledWith(expect.objectContaining({ dataScopeName: 'secondary' }));
  });

  it('wires the channel picker onChange to selectChannel via toChannelOption', async () => {
    const onChange = jest.fn();

    render(
      <QueryEditor
        query={makeQuery({ channel: 'temperature', channelDataType: 'numeric' })}
        onChange={onChange}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await screen.findByTestId('channel-combobox');
    const props = latestComboboxProps('channel-combobox');
    expect(props).toBeDefined();

    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      props!.onChange({ value: 'pressure', label: 'Pressure', dataType: 'numeric' });
    });

    expect(onChange).toHaveBeenCalledWith(
      expect.objectContaining({ channel: 'pressure', channelDataType: 'numeric' })
    );
  });

  // The data scope picker passes the raw query value (`query?.dataScopeName || ''`)
  // straight into the Combobox `value` prop, bypassing the option adapters that the other
  // pickers' value props go through. Nothing else asserts this passthrough, including the
  // template-variable case where the raw `$scope` syntax must reach the picker verbatim.
  it('passes the raw query dataScopeName through to the data scope picker value', async () => {
    post.mockImplementation(async (url: string) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/channels')) {
        return { channels: [] };
      }
      return {};
    });

    render(
      <QueryEditor
        query={makeQuery({ assetRid: ASSET_RID, dataScopeName: '$scope' })}
        onChange={jest.fn()}
        onRunQuery={jest.fn()}
        datasource={mockDatasource}
      />
    );

    await waitFor(() => {
      const props = latestComboboxProps('data-scope-combobox');
      expect(props).toBeDefined();
      expect(props!.value).toBe('$scope');
    });
  });
});

describe('dataset source', () => {
  const DATASET_A = 'ri.scout.main.dataset.aaa';
  const DATASET_B = 'ri.scout.main.dataset.bbb';
  const DATASETS: Record<string, { rid: string; name: string; startMs?: number; endMs?: number }> = {
    [DATASET_A]: {
      rid: DATASET_A,
      name: 'Dataset A',
      startMs: Date.UTC(2026, 0, 2, 3, 4, 5),
      endMs: Date.UTC(2026, 0, 9),
    },
    [DATASET_B]: { rid: DATASET_B, name: 'Dataset B' },
  };
  const assetQuery: NominalQuery = {
    refId: 'A',
    queryType: 'compute',
    assetRid: ASSET_RID,
    dataScopeName: 'default',
    channel: 'temp',
    channelDataType: 'numeric',
  };
  const datasetQuery: NominalQuery = {
    refId: 'A',
    queryType: 'compute',
    datasetRid: DATASET_A,
    channel: 'temp',
    channelDataType: 'numeric',
  };
  let channelTypeByRid: Record<string, string>;
  let datasetsTruncated: boolean;

  beforeEach(() => {
    channelTypeByRid = { [DATASET_A]: 'numeric', [DATASET_B]: 'string' };
    datasetsTruncated = false;
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/assets-by-rid')) {
        return { [ASSET_RID]: ASSET };
      }
      if (url.endsWith('/datasets-by-rid')) {
        return body.rids.flatMap((rid: string) => (DATASETS[rid] ? [DATASETS[rid]] : []));
      }
      if (url.endsWith('/datasets')) {
        return { datasets: Object.values(DATASETS), truncated: datasetsTruncated };
      }
      if (url.endsWith('/channels')) {
        return { channels: [{ name: 'temp', dataType: channelTypeByRid[body.dataSourceRids[0]] ?? 'numeric' }] };
      }
      if (url.endsWith('/runs') || url.endsWith('/runs-by-rid')) {
        return [{ rid: RUN_ONE_RID, title: 'Run One', runNumber: 1, startMs: 0, assetRids: [ASSET_RID] }];
      }
      return {};
    });
  });

  it('follows the datasetRid key and shows the saved dataset name', async () => {
    await renderEditor(datasetQuery);
    expect(screen.getByRole('radio', { name: 'Dataset' })).toBeChecked();
    expect(screen.getByTestId('dataset-combobox')).toHaveValue('Dataset A');
    expect(screen.queryByTestId('asset-combobox')).not.toBeInTheDocument();
    expect(screen.queryByTestId('data-scope-combobox')).not.toBeInTheDocument();
    expect(screen.getByTestId('channel-combobox')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: DATASET_A })).toBeInTheDocument();
    expect(screen.getByTitle('Dataset A')).toHaveTextContent('Dataset A');
  });

  it.each([
    ['inside', Date.UTC(2026, 0, 5), Date.UTC(2026, 0, 6), false],
    ['overlapping the start', Date.UTC(2026, 0, 1), Date.UTC(2026, 0, 3), false],
    ['before', Date.UTC(2025, 11, 1), Date.UTC(2026, 0, 1), true],
    ['after', Date.UTC(2026, 0, 10), Date.UTC(2026, 0, 11), true],
  ])('shows the dataset data range and warns only when the time range misses it: %s', async (_, from, to, warns) => {
    await renderEditor(datasetQuery, makeTimeRange(dateTime(from), dateTime(to)));
    expect(screen.getByText('Data:')).toBeInTheDocument();
    expect(!!screen.queryByText('No data in the selected time range')).toBe(warns);
  });

  it('writes nothing when the source is switched without a pick', async () => {
    const onChange = await renderEditor(assetQuery);
    fireEvent.click(screen.getByRole('radio', { name: 'Dataset' }));
    expect(screen.getByTestId('dataset-combobox')).toBeInTheDocument();
    expect(screen.queryByTestId('channel-combobox')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('radio', { name: 'Asset | Run' }));
    await settleEffects();
    expect(screen.getByTestId('asset-combobox')).toHaveValue('Test Asset');
    expect(onChange).not.toHaveBeenCalled();
  });

  it('stays on Dataset when an asset lookup started before the switch finishes after it', async () => {
    let finishLookup!: () => void;
    const lookup = new Promise<void>((resolve) => (finishLookup = resolve));
    const route = post.getMockImplementation()!;
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/assets-by-rid')) {
        await lookup;
      }
      return route(url, body);
    });
    const onChange = await renderEditor({ refId: 'A', queryType: 'compute' } as NominalQuery);
    await pickOption('asset-combobox', ASSET_RID);
    fireEvent.click(screen.getByRole('radio', { name: 'Dataset' }));
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => finishLookup());
    await settleEffects();
    expect(screen.getByRole('radio', { name: 'Dataset' })).toBeChecked();
    expect(lastWrite(onChange)).not.toHaveProperty('dataScopeName');

    // Back on Asset, the asset's only data scope is filled in.
    fireEvent.click(screen.getByRole('radio', { name: 'Asset | Run' }));
    await settleEffects();
    expect(lastWrite(onChange)).toMatchObject({ assetRid: ASSET_RID, dataScopeName: 'default' });
  });

  it('looks a dataset up again when it is picked again after a lookup found nothing', async () => {
    const route = post.getMockImplementation()!;
    let lookups = 0;
    post.mockImplementation(async (url: string, body: any) =>
      url.endsWith('/datasets-by-rid') && lookups++ === 0 ? [] : route(url, body)
    );
    await renderEditor(datasetQuery);
    expect(screen.getByText('Dataset not found')).toBeInTheDocument();

    await pickOption('dataset-combobox', DATASET_A);
    expect(screen.queryByText('Dataset not found')).not.toBeInTheDocument();
    expect(screen.getByTestId('dataset-combobox')).toHaveValue('Dataset A');
    expect(screen.getByTestId('channel-combobox')).toBeInTheDocument();
  });

  it('drops the other source keys on each pick and writes nothing on a switch between picks', async () => {
    const onChange = await renderEditor(assetQuery);
    fireEvent.click(screen.getByRole('radio', { name: 'Dataset' }));
    await pickOption('dataset-combobox', DATASET_A);
    const pickedDataset = lastWrite(onChange);
    expect(pickedDataset).toMatchObject({ datasetRid: DATASET_A, channel: 'temp', channelDataType: 'numeric' });
    expect(pickedDataset).not.toHaveProperty('assetRid');
    expect(pickedDataset).not.toHaveProperty('dataScopeName');

    const writes = onChange.mock.calls.length;
    const channelRequests = requestsTo('channels').length;
    fireEvent.click(screen.getByRole('radio', { name: 'Asset | Run' }));
    await settleEffects();
    expect(onChange).toHaveBeenCalledTimes(writes);
    expect(requestsTo('channels')).toHaveLength(channelRequests);
    expect(screen.queryByText('Test Asset')).not.toBeInTheDocument();

    await pickOption('asset-combobox', ASSET_RID);
    const pickedAsset = lastWrite(onChange);
    expect(pickedAsset).toMatchObject({ assetRid: ASSET_RID, channel: 'temp' });
    expect(pickedAsset).not.toHaveProperty('datasetRid');
  });

  it('holds the source choice across a copy of the query and releases it once the source changes', async () => {
    const { rerender } = render(editor(assetQuery));
    await settleEffects();
    fireEvent.click(screen.getByRole('radio', { name: 'Dataset' }));
    rerender(editor({ ...assetQuery }));
    await settleEffects();
    expect(screen.getByRole('radio', { name: 'Dataset' })).toBeChecked();

    // Explore loading another query from history while the editor stays mounted.
    rerender(editor({ ...assetQuery, assetRid: 'ri.scout.main.asset.other' }));
    await settleEffects();
    expect(screen.getByRole('radio', { name: 'Asset | Run' })).toBeChecked();
    expect(screen.getByTestId('asset-combobox')).toBeInTheDocument();
    rerender(editor(assetQuery));
    await settleEffects();
    expect(screen.getByRole('radio', { name: 'Asset | Run' })).toBeChecked();
  });

  it.each([
    ['a dataset on an asset query', assetQuery, 'Dataset', 'dataset', DATASET_A, ['assetRid', 'dataScopeName']],
    ['an asset on a dataset query', datasetQuery, 'Asset | Run', 'asset', ASSET_RID, ['datasetRid']],
    ['a run on a dataset query', datasetQuery, 'Asset | Run', 'run', RUN_ONE_RID, ['datasetRid']],
  ] as const)(
    'clears the other source in the alert rule editor when picking %s',
    async (_, initial, radio, field, rid, cleared) => {
      render(<Host initial={initial} app={CoreApp.UnifiedAlerting} merge />);
      await settleEffects();
      fireEvent.click(screen.getByRole('radio', { name: radio }));
      await pickOption(`${field}-combobox`, rid);
      expect(current).toMatchObject({ [`${field}Rid`]: rid, channel: 'temp' });
      for (const key of cleared) {
        expect(current[key]).toBeUndefined();
      }
      expect(screen.getByRole('radio', { name: radio })).toBeChecked();
    }
  );

  // An alert rule made from a panel holds the panel's variable names next to the RIDs they resolved to.
  it.each([
    ['an asset on a $dataset query', { ...datasetQuery, templateSources: { datasetRid: '$dataset' } }, 'Asset | Run', 'asset', ASSET_RID],
    ['a dataset on an $asset query', { ...assetQuery, templateSources: { assetRid: '$asset' } }, 'Dataset', 'dataset', DATASET_A],
  ] as const)('drops the panel variable names in the alert rule editor when picking %s', async (_, initial, radio, field, rid) => {
    render(<Host initial={initial as NominalQuery} app={CoreApp.UnifiedAlerting} merge />);
    await settleEffects();
    fireEvent.click(screen.getByRole('radio', { name: radio }));
    await pickOption(`${field}-combobox`, rid);
    expect((current as { templateSources?: object }).templateSources).toBeUndefined();
  });

  it('opens an asset query in Asset mode, even with an empty datasetRid', async () => {
    await renderEditor({ ...assetQuery, datasetRid: '' });
    expect(screen.getByRole('radio', { name: 'Asset | Run' })).toBeChecked();
    expect(screen.getByTestId('asset-combobox')).toHaveValue('Test Asset');
    expect(screen.getByTestId('data-scope-combobox')).toBeInTheDocument();
    expect(screen.queryByTestId('dataset-combobox')).not.toBeInTheDocument();
  });

  it.each([
    ['dataset', '$ds', DATASET_A, 'Dataset A'],
    ['asset', '$asset', ASSET_RID, 'Test Asset'],
  ])(
    'shows an inline error and fetches nothing when the %s field resolves to a non-RID value',
    async (field, variable, loadedRid, loadedTitle) => {
      const query = (
        field === 'dataset' ? { ...datasetQuery, datasetRid: variable } : { ...assetQuery, assetRid: variable }
      ) as NominalQuery;
      mockReplaceOverrides[variable] = loadedRid;
      const { rerender } = render(editor(query));
      await settleEffects();
      expect((screen.getByTestId(`${field}-combobox`) as HTMLInputElement).value).toContain(loadedTitle);

      const wrongTypeMessage = field === 'dataset' ? 'Not a dataset RID' : 'Not an asset RID';
      for (const [resolved, message] of [
        [`{${DATASET_A},${DATASET_B}}`, 'Has 2 values. Pick one.'],
        [`${DATASET_A},${DATASET_B}`, 'Has 2 values. Pick one.'],
        [field === 'dataset' ? ASSET_RID : DATASET_A, wrongTypeMessage],
      ]) {
        const requestsBefore = post.mock.calls.length;
        mockReplaceOverrides[variable] = resolved;
        rerender(editor({ ...query }));
        await settleEffects();
        expect(screen.getByText(message)).toBeInTheDocument();
        expect(post.mock.calls.slice(requestsBefore)).toHaveLength(0);
        expect(screen.queryByText(loadedTitle)).not.toBeInTheDocument();
        expect((screen.getByTestId(`${field}-combobox`) as HTMLInputElement).value).not.toContain(loadedTitle);
        expect(screen.queryByTestId('channel-combobox')).not.toBeInTheDocument();
      }
    }
  );

  it.each([
    ['dataset', datasetQuery, ASSET_RID, 'Not a dataset RID', DATASET_B, 'Asset | Run'],
    ['asset', assetQuery, DATASET_A, 'Not an asset RID', ASSET_RID, 'Dataset'],
  ] as const)(
    'keeps the %s for a typed RID of the other type until a valid pick or a source switch',
    async (field, query, wrongRid, message, validRid, otherSource) => {
      const onChange = await renderEditor(query);
      const submit = (value: string) => pickOption(`${field}-combobox`, value);

      await submit(wrongRid);
      expect(screen.getByText(message)).toBeInTheDocument();
      expect(onChange).not.toHaveBeenCalled();

      await submit(validRid);
      expect(screen.queryByText(message)).not.toBeInTheDocument();

      await submit(wrongRid);
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      act(() => screen.getByRole('radio', { name: otherSource }).click());
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      act(() => screen.getByRole('radio', { name: field === 'dataset' ? 'Dataset' : 'Asset | Run' }).click());
      expect(screen.queryByText(message)).not.toBeInTheDocument();
    }
  );

  it("resolves a repeated panel's own value of a multi-value asset variable", async () => {
    mockReplaceOverrides['$asset'] = `{${ASSET_RID},ri.scout.main.asset.other}`;
    render(
      editor(
        { ...assetQuery, assetRid: '$asset' },
        { data: { request: { scopedVars: { asset: { value: ASSET_RID } } } } as any }
      )
    );
    await settleEffects();
    expect((screen.getByTestId('asset-combobox') as HTMLInputElement).value).toContain('Test Asset');
    expect(screen.getByTestId('channel-combobox')).toBeInTheDocument();
  });

  it('keeps no empty data scope when a channel is picked on a dataset query', async () => {
    const onChange = await renderEditor(datasetQuery);
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    act(() =>
      latestComboboxProps('channel-combobox')!.onChange({ value: 'pressure', label: 'pressure', dataType: 'numeric' })
    );
    expect(lastWrite(onChange)).not.toHaveProperty('dataScopeName');
  });

  it('runs a dataset query when the dataset changes, not on mount', async () => {
    const onRunQuery = jest.fn();
    render(<Host initial={datasetQuery} onRunQuery={onRunQuery} />);
    await settleEffects();
    expect(onRunQuery).not.toHaveBeenCalled();
    await pickOption('dataset-combobox', DATASET_B);
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('re-infers a kept channel type after the source changes and not on mount', async () => {
    const onChange = await renderEditor(datasetQuery);
    expect(requestsTo('channels')).toHaveLength(0);

    await pickOption('dataset-combobox', DATASET_B);
    await waitFor(() =>
      expect(lastWrite(onChange)).toMatchObject({ datasetRid: DATASET_B, channelDataType: 'string' })
    );
  });

  it.each([
    ['a kept', 'temp'],
    ['a templated', '$chan'],
  ])('shows the type %s channel has on a dataset a variable switches to, without writing it', async (_, channel) => {
    channelTypeByRid[DATASET_B] = 'log';
    mockReplaceOverrides.$chan = 'temp';
    const routes = post.getMockImplementation()!;
    let releaseA: () => void = () => undefined;
    post.mockImplementation((url: string, body: any) =>
      url.endsWith('/channels') && body.dataSourceRids[0] === DATASET_A
        ? new Promise((resolve) => (releaseA = () => resolve(routes(url, body))))
        : routes(url, body)
    );
    const onChange = jest.fn();
    const query = { ...datasetQuery, datasetRid: '$ds', channel };
    const showDataset = async (rid: string) => {
      mockReplaceOverrides.$ds = rid;
      rerender(editor(query, { onChange }));
      await settleEffects();
    };
    mockReplaceOverrides.$ds = DATASET_A;
    const { rerender } = render(editor(query, { onChange }));
    await settleEffects();
    expect(screen.getByTestId('aggregation-multi-combobox')).toBeInTheDocument();

    await showDataset(DATASET_B);
    expect(screen.getByDisplayValue('Logs (raw)')).toBeInTheDocument();

    // The saved type stands in while the lookup for A is pending, and its late answer is dropped.
    await showDataset(DATASET_A);
    expect(screen.getByTestId('aggregation-multi-combobox')).toBeInTheDocument();
    await showDataset(DATASET_B);
    expect(screen.getByDisplayValue('Logs (raw)')).toBeInTheDocument();
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => releaseA());
    expect(screen.getByDisplayValue('Logs (raw)')).toBeInTheDocument();
    expect(screen.queryByTestId('aggregation-multi-combobox')).not.toBeInTheDocument();
    expect(onChange).not.toHaveBeenCalled();
  });

  it('re-infers a kept channel type after the data scope changes', async () => {
    const twoScopeAsset = {
      ...ASSET,
      dataScopes: [
        { dataScopeName: 'default', dataSource: { type: 'dataset', dataset: DATASET_A } },
        { dataScopeName: 'other', dataSource: { type: 'dataset', dataset: DATASET_B } },
      ],
    };
    const routes = post.getMockImplementation()!;
    post.mockImplementation(async (url: string, body: any) =>
      url.endsWith('/assets-by-rid') ? { [ASSET_RID]: twoScopeAsset } : routes(url, body)
    );
    const onChange = await renderEditor(assetQuery);
    expect(requestsTo('channels')).toHaveLength(0);

    await pickOption('data-scope-combobox', 'other');
    await waitFor(() =>
      expect(lastWrite(onChange)).toMatchObject({ dataScopeName: 'other', channelDataType: 'string' })
    );
  });

  it('lists datasets with their start time and lists variables for $ text', async () => {
    await renderEditor(datasetQuery);
    expect(await loadOptions('dataset-combobox', 'a')).toEqual([
      { label: 'Dataset A', value: DATASET_A, description: expect.stringContaining('2026') },
      { label: 'Dataset B', value: DATASET_B, description: undefined },
    ]);
    expect(requestsTo('datasets').at(-1)![1]).toEqual({ searchText: 'a' });
    expect(await loadOptions('dataset-combobox', '$dsv')).toEqual([
      { value: '$dsvar', description: 'Dashboard variable: Dataset var' },
    ]);
  });

  it('tells the user while the dataset menu is open that its search left out matches', async () => {
    await renderEditor(datasetQuery);
    // The Combobox marks its input expanded while the menu is open.
    const setMenuOpen = (open: boolean) =>
      screen.getByTestId('dataset-combobox').setAttribute('aria-expanded', String(open));
    const search = (text: string) => loadOptions('dataset-combobox', text);
    const noticeShown = () => {
      const notice = screen.queryByText('More datasets may match. Refine your search.');
      return notice !== null && getComputedStyle(notice).display !== 'none';
    };
    datasetsTruncated = true;

    setMenuOpen(true);
    await search('');
    expect(noticeShown()).toBe(true);
    setMenuOpen(false);
    expect(noticeShown()).toBe(false);

    setMenuOpen(true);
    await search('a');
    expect(noticeShown()).toBe(true);
    post.mockRejectedValueOnce(new Error('search failed'));
    await search('ab');
    expect(noticeShown()).toBe(false);

    let resolveSearch!: (result: unknown) => void;
    post.mockImplementationOnce(() => new Promise((resolve) => (resolveSearch = resolve)));
    const lateSearch = latestComboboxProps('dataset-combobox')!.options('a');
    datasetsTruncated = false;
    await search('ab');
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      resolveSearch({ datasets: Object.values(DATASETS), truncated: true });
      await lateSearch;
    });
    expect(noticeShown()).toBe(false);

    datasetsTruncated = true;
    await search('a');
    expect(noticeShown()).toBe(true);
    await search('$');
    expect(noticeShown()).toBe(false);
  });

  it('does not alert for a dataset search superseded by a $ search', async () => {
    await renderEditor(datasetQuery);
    let rejectSearch!: (error: Error) => void;
    post.mockImplementationOnce(() => new Promise((_, reject) => (rejectSearch = reject)));
    const loader = latestComboboxProps('dataset-combobox')!.options;
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      const superseded = loader('a');
      await loader('$dsv');
      rejectSearch(new Error('superseded'));
      await superseded;
    });
    expect(publish).not.toHaveBeenCalled();
  });

  it.each([
    ['dataset', 'Asset | Run'],
    ['asset', 'Dataset'],
    ['run', 'Dataset'],
  ])('does not alert for a %s search that fails after a switch to %s', async (picker, other) => {
    await renderEditor(picker === 'dataset' ? datasetQuery : assetQuery);
    let rejectSearch!: (error: Error) => void;
    post.mockImplementationOnce(() => new Promise((_, reject) => (rejectSearch = reject)));
    const search = latestComboboxProps(`${picker}-combobox`)!.options('a');
    fireEvent.click(screen.getByRole('radio', { name: other }));
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      rejectSearch(new Error('late'));
      await search;
    });
    expect(publish).not.toHaveBeenCalled();
  });

  it('shows the backend message for a dataset search it rejected', async () => {
    await renderEditor(datasetQuery);
    post.mockRejectedValueOnce({ status: 400, data: { error: 'Datasets need an https Nominal API base URL' } });
    await loadOptions('dataset-combobox', 'a');
    expect(publish).toHaveBeenCalledWith(
      expect.objectContaining({
        payload: ['Unable to load Nominal datasets', 'Datasets need an https Nominal API base URL'],
      })
    );
  });

  it('raises a toast for a partial dataset search and still returns the datasets', async () => {
    await renderEditor(datasetQuery);
    post.mockResolvedValueOnce({ datasets: Object.values(DATASETS), truncated: true, partial: true });
    expect(await loadOptions('dataset-combobox', 'a')).toHaveLength(Object.keys(DATASETS).length);
    expect(publish).toHaveBeenCalledWith(
      expect.objectContaining({ payload: ['Unable to load all Nominal datasets', expect.any(String)] })
    );
  });

  it('keeps a dataset usable when its name lookup fails', async () => {
    const respond = post.getMockImplementation()!;
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/datasets-by-rid')) {
        throw new Error('lookup failed');
      }
      return respond(url, body);
    });
    await renderEditor(datasetQuery);
    expect(publish).toHaveBeenCalledWith(
      expect.objectContaining({ payload: ['Unable to load Nominal dataset', expect.any(String)] })
    );
    expect(screen.queryByText('Dataset not found')).not.toBeInTheDocument();
    expect(screen.getByTestId('channel-combobox')).toBeInTheDocument();
  });

  it('shows the invalid state for a dataset that is not found', async () => {
    await renderEditor({ ...datasetQuery, datasetRid: 'ri.scout.main.dataset.missing' });
    expect(screen.getByText('Dataset not found')).toBeInTheDocument();
    expect(requestsTo('channels')).toHaveLength(0);
    expect(screen.queryByTestId('channel-combobox')).not.toBeInTheDocument();
  });

  it('shows the invalid state for an asset that is not found, and looks it up again when picked again', async () => {
    const route = post.getMockImplementation()!;
    let lookups = 0;
    post.mockImplementation(async (url: string, body: any) =>
      url.endsWith('/assets-by-rid') && lookups++ === 0 ? {} : route(url, body)
    );
    await renderEditor(assetQuery);
    expect(screen.getByText('Asset not found')).toBeInTheDocument();
    expect(screen.queryByTestId('data-scope-combobox')).not.toBeInTheDocument();
    expect(screen.queryByTestId('channel-combobox')).not.toBeInTheDocument();
    expect(requestsTo('channels')).toHaveLength(0);
    expect(requestsTo('assets-by-rid')).toHaveLength(1);

    await pickOption('asset-combobox', ASSET_RID);
    expect(requestsTo('assets-by-rid')).toHaveLength(2);
    expect(screen.queryByText('Asset not found')).not.toBeInTheDocument();
    expect(screen.getByTestId('channel-combobox')).toBeInTheDocument();
  });

  it('searches channels in the data scope a templated scope resolves to', async () => {
    const multiScopeAsset = {
      ...ASSET,
      dataScopes: [
        { dataScopeName: 'scope-a', dataSource: { type: 'dataset', dataset: DATASET_A } },
        { dataScopeName: 'scope-b', dataSource: { type: 'dataset', dataset: DATASET_B } },
      ],
    };
    post.mockImplementation(async (url: string) =>
      url.endsWith('/assets-by-rid') ? { [ASSET_RID]: multiScopeAsset } : { channels: [] }
    );
    mockReplaceOverrides['$scope'] = 'scope-b';
    await renderEditor({ ...assetQuery, dataScopeName: '$scope' });
    await loadOptions('channel-combobox', '');
    expect(requestsTo('channels').at(-1)![1]).toMatchObject({ dataSourceRids: [DATASET_B] });
  });
});

describe('run field', () => {
  const ASSET_B = { ...ASSET, rid: ASSET_B_RID, title: 'Asset B' };
  const startMs = Date.UTC(2026, 10, 3, 14, 2);
  const run = (rid: string, title: string, assetRids: string[], endMs?: number) => ({
    rid,
    title,
    runNumber: 1,
    startMs,
    endMs,
    assetRids,
  });
  const RUNS = [
    run(RUN_ONE_RID, 'Run One', [ASSET_RID]),
    run(RUN_TWO_RID, 'Run Two', [ASSET_RID, ASSET_B_RID], startMs + 60000),
    run(RUN_OTHER_RID, 'Run Other', [ASSET_B_RID]),
  ];
  const base = { refId: 'A', queryType: 'compute' } as const;
  const clear = async (testId: string) => {
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    act(() => latestComboboxProps(testId)!.onChange(null));
    await settleEffects();
  };

  beforeEach(() => {
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/assets-by-rid')) {
        return Object.fromEntries([ASSET, ASSET_B].filter((a) => body.includes(a.rid)).map((a) => [a.rid, a]));
      }
      if (url.endsWith('/search-assets')) {
        return { results: [ASSET, ASSET_B] };
      }
      if (url.endsWith('/runs-by-rid')) {
        return RUNS.filter((r) => body.rids.includes(r.rid));
      }
      if (url.endsWith('/runs')) {
        return RUNS.filter((r) => !body.assetRids || body.assetRids.some((rid: string) => r.assetRids.includes(rid)));
      }
      return { channels: [{ name: 'temp', dataType: 'numeric' }] };
    });
  });

  it('narrows the Run menu to the asset and saves both RIDs, whichever is picked first', async () => {
    const onChange = await renderEditor({ ...base, assetRid: ASSET_RID });
    const options = (await loadOptions('run-combobox', '')) as Array<{ value: string }>;
    expect(options.map((o) => o.value)).toEqual([RUN_ONE_RID, RUN_TWO_RID]);
    expect(requestsTo('runs').at(-1)![1]).toMatchObject({ assetRids: [ASSET_RID] });
    await pickOption('run-combobox', RUN_ONE_RID);
    expect(lastWrite(onChange)).toMatchObject({ assetRid: ASSET_RID, runRid: RUN_ONE_RID });
  });

  it('reads a run alone from its only asset, saving that asset only when it is picked', async () => {
    const onChange = await renderEditor({ ...base, runRid: RUN_ONE_RID });
    expect(onChange).not.toHaveBeenCalled();
    expect(screen.getByTestId('asset-combobox')).toHaveValue('');
    expect(screen.getByTestId('asset-combobox')).toHaveAttribute('placeholder', 'From run: Test Asset');
    expect(screen.getByTestId('data-scope-combobox')).toBeInTheDocument();

    await pickOption('data-scope-combobox', 'default');
    expect(lastWrite(onChange)).toMatchObject({ runRid: RUN_ONE_RID, dataScopeName: 'default' });
    expect(lastWrite(onChange)).not.toHaveProperty('assetRid');

    await pickOption('asset-combobox', ASSET_RID);
    expect(lastWrite(onChange)).toMatchObject({ runRid: RUN_ONE_RID, assetRid: ASSET_RID, dataScopeName: 'default' });
  });

  it.each([
    ['clearing the run', async () => clear('run-combobox')],
    ['switching to a multi-asset run', async () => pickOption('run-combobox', RUN_TWO_RID)],
  ])('drops the asset the run implied after %s', async (_, change) => {
    render(<Host initial={{ ...base, runRid: RUN_ONE_RID }} />);
    await settleEffects();
    expect(screen.getByText('Data Scopes:')).toBeInTheDocument();
    await change();
    expect(screen.queryByText('Data Scopes:')).not.toBeInTheDocument();
  });

  it('fills the data scope for a run alone picked from an empty query, still without the asset', async () => {
    const onChange = await renderEditor(base);
    await pickOption('run-combobox', RUN_ONE_RID);
    expect(lastWrite(onChange)).toMatchObject({ runRid: RUN_ONE_RID, dataScopeName: 'default' });
    expect(lastWrite(onChange)).not.toHaveProperty('assetRid');
  });

  it('asks for one of the assets of a multi-asset run, listing them first, then saves both RIDs', async () => {
    const onChange = await renderEditor({ ...base, runRid: RUN_TWO_RID });
    expect(screen.getByText('This run has 2 assets. Pick one.')).toBeInTheDocument();
    expect(screen.queryByTestId('data-scope-combobox')).not.toBeInTheDocument();
    const options = (await loadOptions('asset-combobox', '')) as Array<{ value: string; group: string }>;
    expect(options.map((o) => [o.group, o.value])).toEqual([
      ['In this run', ASSET_RID],
      ['In this run', ASSET_B_RID],
    ]);
    await pickOption('asset-combobox', ASSET_B_RID);
    expect(lastWrite(onChange)).toMatchObject({ assetRid: ASSET_B_RID, runRid: RUN_TWO_RID });
    expect(screen.queryByText('This run has 2 assets. Pick one.')).not.toBeInTheDocument();
  });

  it("lists a run's assets again after the first request fails for a reason that can pass", async () => {
    const respond = post.getMockImplementation()!;
    let failed = false;
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/assets-by-rid') && !failed) {
        failed = true;
        throw { status: 502 };
      }
      return respond(url, body);
    });
    await renderEditor({ ...base, runRid: RUN_TWO_RID });
    await loadOptions('asset-combobox', '');
    const options = (await loadOptions('asset-combobox', '')) as Array<{ group: string }>;
    expect(options.map((o) => o.group)).toContain('In this run');
  });

  it('flags an asset that is not in the run and keeps both values', async () => {
    const onChange = await renderEditor({ ...base, assetRid: ASSET_RID, runRid: RUN_OTHER_RID });
    expect(screen.getByText('Not a run of the selected asset')).toBeInTheDocument();
    expect(screen.getByTestId('asset-combobox')).toHaveValue('Test Asset');
    expect((screen.getByTestId('run-combobox') as HTMLInputElement).value).toMatch(/^Run Other/);
    expect(onChange).not.toHaveBeenCalled();
  });

  it.each([
    ['asset', 'asset-combobox', 'assetRid', 'runRid'],
    ['run', 'run-combobox', 'runRid', 'assetRid'],
  ])('clearing the %s removes only its key', async (_, testId, cleared, kept) => {
    const onChange = await renderEditor({
      ...base,
      assetRid: ASSET_RID,
      runRid: RUN_ONE_RID,
      dataScopeName: 'default',
    });
    await clear(testId);
    expect(lastWrite(onChange)).not.toHaveProperty(cleared);
    expect(lastWrite(onChange)).toHaveProperty(kept);
  });

  it('drops the panel variable names in the alert rule editor when clearing the run', async () => {
    const initial = {
      ...base,
      assetRid: ASSET_RID,
      runRid: RUN_ONE_RID,
      dataScopeName: 'default',
      templateSources: { assetRid: '$asset', runRid: '$run' },
    } as NominalQuery;
    render(<Host initial={initial} app={CoreApp.UnifiedAlerting} merge />);
    await settleEffects();
    await clear('run-combobox');
    expect(current.runRid).toBeUndefined();
    expect((current as { templateSources?: object }).templateSources).toBeUndefined();
  });

  it('shows a run variable with its run and reports a run that is not found', async () => {
    await renderEditor({ ...base, runRid: '$run' });
    expect((screen.getByTestId('run-combobox') as HTMLInputElement).value).toMatch(/^\$run \u2192 Run One/);
    mockReplaceOverrides['$run'] = 'ri.scout.main.run.missing';
    await renderEditor({ ...base, runRid: '$run' });
    expect(screen.getByText('Run not found')).toBeInTheDocument();
  });

  it('runs a complete asset query when the run changes, not on mount', async () => {
    const onRunQuery = jest.fn();
    const complete = {
      ...base,
      assetRid: ASSET_RID,
      dataScopeName: 'default',
      channel: 'temp',
      channelDataType: 'numeric',
    };
    render(<Host initial={complete} onRunQuery={onRunQuery} />);
    await settleEffects();
    expect(onRunQuery).not.toHaveBeenCalled();
    await pickOption('run-combobox', RUN_ONE_RID);
    expect(onRunQuery).toHaveBeenCalledTimes(1);
  });

  it('does not rewrite the query when a run variable changes', async () => {
    const onChange = jest.fn();
    const query = { ...base, runRid: '$run', dataScopeName: 'default' };
    const { rerender } = render(editor(query, { onChange }));
    await settleEffects();
    mockReplaceOverrides['$run'] = RUN_OTHER_RID;
    rerender(editor(query, { onChange }));
    await settleEffects();
    expect(onChange).not.toHaveBeenCalled();
  });

  it('reports a typed value that is not a run RID and keeps the run', async () => {
    const onChange = await renderEditor({ ...base, runRid: RUN_ONE_RID });
    onChange.mockClear();
    await pickOption('run-combobox', ASSET_RID);
    expect(screen.getByText('Not a run RID')).toBeInTheDocument();
    expect(onChange).not.toHaveBeenCalled();
  });

  it('labels a run variable set to All', async () => {
    mockReplaceOverrides['$allruns'] = `${RUN_ONE_RID},${RUN_TWO_RID}`;
    await renderEditor({ ...base, assetRid: ASSET_RID, runRid: '$allruns' });
    expect(screen.getByTestId('run-combobox')).toHaveValue('$allruns \u2192 All runs');
  });

  it.each([
    ['an unexplained failure', new Error('down'), 'Unable to load the run. Pick it again to retry.'],
    ['a rejected request', { status: 400, data: { error: 'Run lookup rejected' } }, 'Run lookup rejected'],
  ])('retries a lookup that failed with %s when the run is picked again', async (_, failure, message) => {
    const route = post.getMockImplementation()!;
    let lookups = 0;
    post.mockImplementation(async (url: string, body: any) => {
      if (url.endsWith('/runs-by-rid') && lookups++ === 0) {
        throw failure;
      }
      return route(url, body);
    });
    await renderEditor({ ...base, runRid: RUN_ONE_RID });
    expect(screen.getByText(message)).toBeInTheDocument();
    await pickOption('run-combobox', RUN_ONE_RID);
    expect(screen.queryByText(message)).not.toBeInTheDocument();
    expect((screen.getByTestId('run-combobox') as HTMLInputElement).value).toMatch(/^Run One/);
  });

  it.each([
    [CoreApp.Dashboard, true],
    [CoreApp.PanelEditor, true],
    [CoreApp.Explore, false],
  ])('shows Snap to run in %s: %s', async (app, shown) => {
    render(editor({ ...base, runRid: RUN_ONE_RID }, { app }));
    await settleEffects();
    expect(!!screen.queryByRole('button', { name: 'Snap to run' })).toBe(shown);
  });

  it.each([
    ['neither', {}, true, 'Search runs or paste a RID...'],
    ['an asset', { assetRid: ASSET_RID }, false, 'Any run'],
    ['an asset variable', { assetRid: '$asset' }, false, 'Any run'],
    ['a run', { runRid: RUN_ONE_RID }, false, 'Search runs or paste a RID...'],
    ['both', { assetRid: ASSET_RID, runRid: RUN_ONE_RID }, false, 'Any run'],
  ])('with %s picked, shows the source hint: %s', async (_, picked, hint, runPlaceholder) => {
    await renderEditor({ ...base, ...picked });
    expect(!!screen.queryByText('Pick an asset, a run, or both.')).toBe(hint);
    expect(latestComboboxProps('run-combobox')!.placeholder).toBe(runPlaceholder);
  });

  it("searches tags in the run's part of the asset", async () => {
    const route = post.getMockImplementation()!;
    post.mockImplementation(async (url: string, body: any) =>
      url.endsWith('/tag-keys') ? { values: [] } : route(url, body)
    );
    const range = makeTimeRange(dateTime(startMs), dateTime(startMs + 60000));
    await renderEditor(
      {
        ...base,
        assetRid: ASSET_RID,
        runRid: '$run',
        dataScopeName: 'default',
        channel: 'temp',
        channelDataType: 'numeric',
        tagFilters: [{ key: '', operator: '=', values: [] }],
      },
      range
    );
    fireEvent.click(screen.getByRole('button', { name: /Tags/ }));
    const keyPicker = mockComboboxProps.mock.calls.filter(([props]) => props.placeholder === 'Tag key').at(-1)![0];
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      await keyPicker.options('');
    });
    expect(requestsTo('tag-keys').at(-1)![1].sources).toEqual([
      { assetRid: ASSET_RID, dataScopeName: 'default', runRid: RUN_ONE_RID },
    ]);
  });

  it('reads the one asset of a multi-value asset that is in the run', async () => {
    mockReplaceOverrides['$asset'] = `{${ASSET_B_RID},${ASSET_RID}}`;
    const route = post.getMockImplementation()!;
    post.mockImplementation(async (url: string, body: any) =>
      url.endsWith('/tag-keys') ? { values: [] } : route(url, body)
    );
    const range = makeTimeRange(dateTime(startMs), dateTime(startMs + 60000));
    await renderEditor(
      {
        ...base,
        assetRid: '$asset',
        runRid: RUN_ONE_RID,
        dataScopeName: 'default',
        channel: 'temp',
        channelDataType: 'numeric',
        tagFilters: [{ key: '', operator: '=', values: [] }],
      },
      range
    );
    expect(screen.queryByText('Has 2 values. Pick one.')).not.toBeInTheDocument();
    expect(screen.getByTestId('asset-combobox')).toHaveValue('$asset \u2192 Test Asset');
    await loadOptions('channel-combobox', '');
    expect(requestsTo('channels').at(-1)![1]).toMatchObject({ dataSourceRids: [LOG_DS_RID] });
    fireEvent.click(screen.getByRole('button', { name: /Tags/ }));
    const keyPicker = mockComboboxProps.mock.calls.filter(([props]) => props.placeholder === 'Tag key').at(-1)![0];
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    await act(async () => {
      await keyPicker.options('');
    });
    expect(requestsTo('tag-keys').at(-1)![1].sources).toEqual([
      { assetRid: ASSET_RID, dataScopeName: 'default', runRid: RUN_ONE_RID },
    ]);
  });

  it.each([
    ['several assets', `{${ASSET_RID},ri.scout.main.asset.ccc,${ASSET_B_RID}}`, 'Has 2 values in this run. Pick one.'],
    [
      'no asset',
      '{ri.scout.main.asset.ccc,ri.scout.main.asset.ddd}',
      `Asset $asset, currently {ri.scout.main.asset.ccc,ri.scout.main.asset.ddd}, is not part of run ${formatRunLabel(
        RUNS[1]
      )}.`,
    ],
  ])('flags a multi-value asset with %s in a run of two assets', async (_, assets, message) => {
    mockReplaceOverrides['$asset'] = assets;
    await renderEditor({ ...base, assetRid: '$asset', runRid: RUN_TWO_RID });
    expect(screen.getByText(message)).toBeInTheDocument();
    expect(screen.queryByTestId('data-scope-combobox')).not.toBeInTheDocument();
  });

  it('snaps the dashboard to the run window, to now for an open run', async () => {
    render(editor({ ...base, runRid: RUN_ONE_RID }, { app: CoreApp.Dashboard }));
    await settleEffects();
    fireEvent.click(screen.getByRole('button', { name: 'Snap to run' }));
    expect(partial).toHaveBeenCalledWith({ from: startMs, to: 'now' });
  });
});
