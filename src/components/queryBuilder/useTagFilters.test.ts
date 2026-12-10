// eslint-disable-next-line @typescript-eslint/no-deprecated
import { renderHook } from '@testing-library/react';
import { createDataFrame, dateTime, DataFrameType, FieldType, type TimeRange } from '@grafana/data';
import type { NominalQuery, TagFilter } from '../../types';
import { fetchTagKeys, fetchTagValues } from '../../utils/api';
import type { SourceMode } from './queryBuilderTypes';
import { useNominalQueryBuilder } from './useNominalQueryBuilder';
import { useTagFilters } from './useTagFilters';

const publish = jest.fn();
const VARIABLES: Record<string, string | string[]> = { unit: ['a', 'b'], asset: 'ri.asset.9', chan: 'rpm' };
jest.mock('@grafana/runtime', () => ({
  getTemplateSrv: jest.fn(() => ({
    getVariables: () => [{ name: 'unit' }],
    replace: (text: string, _vars: unknown, format?: (value: string | string[]) => string) =>
      text.replace(/\$(\w+)/g, (match, name: string) =>
        name in VARIABLES ? (format ? format(VARIABLES[name]) : [VARIABLES[name]].flat().join(',')) : match
      ),
  })),
  getBackendSrv: jest.fn(() => ({ post: jest.fn().mockResolvedValue({}) })),
  getAppEvents: jest.fn(() => ({ publish })),
}));

jest.mock('../../utils/api', () => ({
  ...jest.requireActual('../../utils/api'),
  fetchTagKeys: jest.fn(),
  fetchTagValues: jest.fn(),
}));

const mockFetchTagKeys = fetchTagKeys as jest.MockedFunction<typeof fetchTagKeys>;
const mockFetchTagValues = fetchTagValues as jest.MockedFunction<typeof fetchTagValues>;

const range = { from: dateTime(1000), to: dateTime(2000), raw: { from: 'now-1h', to: 'now' } } as TimeRange;
const assetSource = { assetRid: 'ri.asset.1', dataScopeName: 'scope' };
const query: NominalQuery = {
  refId: 'A',
  tagFilters: [
    { key: 'stage', operator: '=', values: ['one'] },
    { key: 'unit', operator: '!=', values: [] },
  ],
} as NominalQuery;

type Props = Partial<Parameters<typeof useTagFilters>[0]> & { rows?: TagFilter[] };
const render = (initialProps: Props = {}) =>
  renderHook(
    ({ rows = query.tagFilters, ...props }: Props) =>
      useTagFilters({
        query: { ...query, tagFilters: rows },
        onChange: jest.fn(),
        datasourceUrl: '/api/x',
        source: assetSource,
        channel: 'temp',
        range,
        ...props,
      }),
    { initialProps }
  );
const setup = (props?: Props) => render(props).result.current;

describe('useTagFilters', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    mockFetchTagKeys.mockResolvedValue(['stage', 'unit', 'zone']);
    mockFetchTagValues.mockResolvedValue(['one', 'two']);
  });

  it('asks for keys with the asset source, the other rows and the range', async () => {
    await setup().loadKeys('', 1);
    expect(mockFetchTagKeys).toHaveBeenCalledWith(
      '/api/x',
      {
        assetRid: 'ri.asset.1',
        dataScopeName: 'scope',
        channel: 'temp',
        tagFilters: [query.tagFilters![0]],
        from: 1000,
        to: 2000,
      },
      expect.any(String)
    );
  });

  it('asks for keys of a dataset source with the dataset RID only', async () => {
    await setup({ source: { datasetRid: 'ri.dataset.1' } }).loadKeys('', 0);
    expect(mockFetchTagKeys.mock.calls[0][1]).toMatchObject({ datasetRid: 'ri.dataset.1' });
    expect(mockFetchTagKeys.mock.calls[0][1]).not.toHaveProperty('assetRid');
  });

  it('hides keys other rows use, filters by the typed text and adds dashboard variables', async () => {
    const model = setup();
    expect((await model.loadKeys('', 1)).map((o) => o.value)).toEqual(['unit', 'zone', '$unit']);
    expect((await model.loadKeys('zo', 1)).map((o) => o.value)).toEqual(['zone']);
  });

  it('counts the values of a split key under the filters, and skips an unresolved variable key', async () => {
    mockFetchTagValues.mockResolvedValue(Array.from({ length: 501 }, (_, i) => `v${i}`));
    const model = setup();
    expect(await model.countSplitValues('serial')).toBe(501);
    expect(mockFetchTagValues).toHaveBeenCalledWith(
      '/api/x',
      expect.objectContaining({ tagFilters: [query.tagFilters![0]] }),
      'serial',
      expect.any(String)
    );

    mockFetchTagValues.mockClear();
    expect(await model.countSplitValues('$missing')).toBe(0);
    expect(mockFetchTagValues).not.toHaveBeenCalled();
  });

  it('counts several split keys at once without one lookup cancelling another', async () => {
    // Like Grafana, a request cancels the one in flight with the same request ID.
    const inFlight = new Map<string, () => void>();
    mockFetchTagValues.mockImplementation((_url, _source, key, requestId = '') => {
      inFlight.get(requestId)?.();
      return new Promise((resolve, reject) => {
        inFlight.set(requestId, () => reject(new Error('cancelled')));
        setTimeout(() => resolve(key === 'a' ? ['1'] : ['1', '2']));
      });
    });
    const model = setup();
    expect(await Promise.all([model.countSplitValues('a'), model.countSplitValues('b')])).toEqual([1, 2]);
  });

  it('keeps the count lookup when only the range moves, and uses the newest range', async () => {
    const { result, rerender } = render();
    const before = result.current.countSplitValues;
    const moved = { ...range, from: dateTime(3000), to: dateTime(4000) } as TimeRange;
    rerender({ range: moved });
    expect(result.current.countSplitValues).toBe(before);
    await result.current.countSplitValues('serial');
    expect(mockFetchTagValues).toHaveBeenCalledWith(
      '/api/x',
      expect.objectContaining({ from: 3000, to: 4000 }),
      'serial',
      expect.any(String)
    );

    rerender({ range: moved, channel: 'other' });
    expect(result.current.countSplitValues).not.toBe(before);
  });

  it('offers a key a filter uses when choosing keys to split by, and sends no filters', async () => {
    const options = await setup().loadSplitKeys('');
    expect(options.map((o) => o.value)).toEqual(['stage', 'unit', 'zone', '$unit']);
    expect(mockFetchTagKeys.mock.calls[0][1]).toMatchObject({ channel: 'temp', tagFilters: [] });
  });

  it('asks for the values of the row key', async () => {
    const options = await setup().loadValues('tw', 0);
    expect(mockFetchTagValues).toHaveBeenCalledWith(
      '/api/x',
      expect.objectContaining({ channel: 'temp' }),
      'stage',
      expect.any(String)
    );
    expect(options.map((o) => o.value)).toEqual(['two']);
  });

  it('does not fetch values for a row without a key, or anything without a range, but still offers variables', async () => {
    expect((await setup().loadValues('', 5)).map((o) => o.value)).toEqual(['$unit']);
    expect((await setup({ range: undefined }).loadKeys('', 0)).map((o) => o.value)).toEqual(['$unit']);
    expect(mockFetchTagValues).not.toHaveBeenCalled();
    expect(mockFetchTagKeys).not.toHaveBeenCalled();
  });

  it('alerts once and still offers variables when the lookup fails', async () => {
    mockFetchTagKeys.mockRejectedValue(new Error('boom'));
    expect((await setup().loadKeys('', 0)).map((o) => o.value)).toEqual(['$unit']);
    expect(publish).toHaveBeenCalledTimes(1);
  });

  it('does not alert when a lookup fails after the source changed', async () => {
    let reject: (e: Error) => void = () => {};
    mockFetchTagKeys.mockReturnValue(new Promise((_, r) => (reject = r)));
    const { result, rerender } = render();
    const pending = result.current.loadKeys('', 0);
    rerender({ source: { assetRid: 'ri.asset.2' } });
    reject(new Error('boom'));
    await pending;
    expect(publish).not.toHaveBeenCalled();
  });

  it('resolves the other rows, expanding a multi-value variable into separate values', async () => {
    const filters = [
      { key: 'stage', operator: '=' as const, values: ['$unit'] },
      { key: 'unit', operator: '=' as const, values: [] },
    ];
    await setup({ rows: filters }).loadKeys('', 1);
    expect(mockFetchTagKeys.mock.calls[0][1].tagFilters).toEqual([{ key: 'stage', operator: '=', values: ['a', 'b'] }]);
  });

  it('keeps values with a dollar sign and fetches no values for an unresolved key', async () => {
    const filters = [
      { key: 'stage', operator: '=' as const, values: ['$GPGGA'] },
      { key: '$missing', operator: '=' as const, values: ['x'] },
      { key: 'zone', operator: '=' as const, values: ['z'] },
      { key: 'unit', operator: '=' as const, values: [] },
    ];
    const model = setup({ rows: filters });
    await model.loadKeys('', 3);
    expect(mockFetchTagKeys.mock.calls[0][1].tagFilters).toEqual([filters[0], filters[1], filters[2]]);
    expect(await model.loadValues('', 1)).toEqual([{ value: '$unit', description: 'Dashboard variable' }]);
    expect(mockFetchTagValues).not.toHaveBeenCalled();
  });

  it('narrows values by the other rows of the same key', async () => {
    const filters = [
      { key: 'stage', operator: '=' as const, values: [] },
      { key: 'stage', operator: '!=' as const, values: ['a'] },
    ];
    await setup({ rows: filters }).loadValues('', 0);
    expect(mockFetchTagValues.mock.calls[0][1].tagFilters).toEqual([filters[1]]);
  });

  it('fetches a picker list once while typing and again when the source changes', async () => {
    const { result, rerender } = render();
    for (const text of ['', 'o', 'on', 'one']) {
      const options = await result.current.loadValues(text, 0);
      expect(options.map((o) => o.value).filter((v) => !v.startsWith('$'))).toEqual(
        ['one', 'two'].filter((v) => v.includes(text))
      );
    }
    expect(mockFetchTagValues).toHaveBeenCalledTimes(1);

    rerender({ source: { assetRid: 'ri.asset.2' } });
    await result.current.loadValues('', 0);
    expect(mockFetchTagValues).toHaveBeenCalledTimes(2);
  });

  it("does not refetch when the row's own values change, but does when its key changes", async () => {
    const withRow = (key: string, values: string[]) => ({ rows: [{ key, operator: '=' as const, values }] });
    const { result, rerender } = render(withRow('stage', []));
    await result.current.loadValues('', 0);
    rerender(withRow('stage', ['one']));
    await result.current.loadValues('', 0);
    expect(mockFetchTagValues).toHaveBeenCalledTimes(1);

    rerender(withRow('unit', ['one']));
    await result.current.loadValues('', 0);
    expect(mockFetchTagValues).toHaveBeenCalledTimes(2);
  });

  it("replaces a picker's list when its search changes and refetches the old one", async () => {
    const { result, rerender } = render();
    await result.current.loadValues('', 0);
    rerender({ source: { assetRid: 'ri.asset.2' } });
    await result.current.loadValues('', 0);
    rerender({ source: assetSource });
    await result.current.loadValues('', 0);
    expect(mockFetchTagValues).toHaveBeenCalledTimes(3);
  });

  it('shares one key list between pickers that send the same search', async () => {
    const unused = [{ key: '', operator: '=' as const, values: [] }];
    const { result, rerender } = render({ rows: unused });
    await result.current.loadSplitKeys('');
    await result.current.loadKeys('', 0);
    expect(mockFetchTagKeys).toHaveBeenCalledTimes(1);

    const picked = [{ key: 'stage', operator: '=' as const, values: [] }];
    rerender({ rows: picked });
    await result.current.loadKeys('', 0);
    expect(mockFetchTagKeys).toHaveBeenCalledTimes(1);
  });

  it('filters the shared key list by what each picker has taken', async () => {
    const rows = [
      { key: 'stage', operator: '=' as const, values: [] },
      { key: '', operator: '=' as const, values: [] },
    ];
    const model = setup({ rows });
    const split = await model.loadSplitKeys('');
    const second = await model.loadKeys('', 1);
    expect(mockFetchTagKeys).toHaveBeenCalledTimes(1);
    expect(split.map((o) => o.value)).toContain('stage');
    expect(second.map((o) => o.value)).not.toContain('stage');
  });

  it('returns only variables without fetching when the source is unresolved', async () => {
    const options = await setup({ source: undefined }).loadKeys('', 0);
    expect(options.map((o) => o.value)).toEqual(['$unit']);
    expect(mockFetchTagKeys).not.toHaveBeenCalled();
  });

  const renderBuilder = (saved: Partial<NominalQuery>, mode: SourceMode = 'asset') =>
    renderHook(
      (edits: Partial<NominalQuery>) =>
        useNominalQueryBuilder({
          query: { refId: 'A', assetRid: '$asset', dataScopeName: 'scope', ...saved, ...edits } as NominalQuery,
          onChange: jest.fn(),
          onRunQuery: jest.fn(),
          datasourceUrl: '/api/x',
          mode,
          range,
        }),
      { initialProps: {} }
    );

  it.each([
    [
      'searches with the resolved source and channel when the query holds variables',
      '$chan',
      [expect.objectContaining({ assetRid: 'ri.asset.9', dataScopeName: 'scope', channel: 'rpm' })],
    ],
    ['does not search while the channel variable is unresolved', '$gone', []],
  ])('%s', async (_, channel, sources) => {
    const { result } = renderBuilder({ channel });
    await result.current.tagFilters.loadKeys('', 0);
    expect(mockFetchTagKeys.mock.calls.map(([, source]) => source)).toEqual(sources);
  });

  it.each([
    ['asset', { dataScopeName: 'other' }],
    ['dataset', { datasetRid: 'ri.dataset.2' }],
  ] as const)('keeps the %s loaders until the source changes', (mode, edit) => {
    const { result, rerender } = renderBuilder({ datasetRid: 'ri.dataset.1', channel: 'temp' }, mode);
    const { loadKeys, loadValues } = result.current.tagFilters;
    rerender({});
    expect(result.current.tagFilters).toMatchObject({ loadKeys, loadValues });
    rerender(edit);
    expect(result.current.tagFilters.loadKeys).not.toBe(loadKeys);
  });

  describe('on a log channel', () => {
    const logFrame = (refId: string, labels: object[]) =>
      createDataFrame({
        refId,
        meta: { type: DataFrameType.LogLines },
        fields: [{ name: 'labels', type: FieldType.other, values: labels }],
      });
    const series = [
      logFrame('A', [{ site: 'old' }]),
      logFrame('B', [{ site: 'other' }]),
      logFrame('A', [
        { site: 'north', tier: 'web', 'nominal.channel': 'c', ASSET_RID: 'r' },
        { site: 'south' },
        { site: 'north' },
      ]),
    ];
    it('suggests keys and values from the last frame of the query without calling the tag routes', async () => {
      const model = setup({
        rows: [
          { key: 'site', operator: '=~', values: [] },
          { key: 'x', operator: '=', values: [] },
        ],
        isLog: true,
        series,
      });
      expect((await model.loadKeys('', 1)).map((o) => o.value)).toEqual(['tier', '$unit']);
      expect((await model.loadKeys('', 0)).map((o) => o.value)).toEqual(['site', 'tier', '$unit']);
      expect((await model.loadValues('', 0)).map((o) => o.value)).toEqual(['north', 'south', '$unit']);
      expect((await model.loadValues('so', 0)).map((o) => o.value)).toEqual(['south']);
      expect(mockFetchTagKeys).not.toHaveBeenCalled();
      expect(mockFetchTagValues).not.toHaveBeenCalled();
    });

    it('keeps values from earlier frames until the channel changes', async () => {
      const log = { rows: [{ key: 'site', operator: '=' as const, values: ['north'] }], isLog: true };
      const { result, rerender } = render({ ...log, series });
      const values = async () => (await result.current.loadValues('', 0)).map((o) => o.value);
      rerender({ ...log, series: [logFrame('A', [{ site: 'north' }])] });
      expect(await values()).toEqual(['north', 'south', '$unit']);

      rerender({ ...log, series: [logFrame('A', [{ site: 'east' }])], channel: 'other' });
      expect(await values()).toEqual(['east', '$unit']);
    });

    it('keeps at most 10000 values per key, dropping the oldest not in the last frame', async () => {
      const log = { rows: [{ key: 'id', operator: '=' as const, values: [] }], isLog: true };
      const ids = (n: number) => Array.from({ length: 1000 }, (_, i) => ({ id: `${n}-${i}` }));
      const page = (n: number) => [logFrame('A', [{ id: 'steady' }, ...ids(n)])];
      const { result, rerender } = render({ ...log, series: page(0) });
      for (let n = 1; n <= 10; n++) {
        rerender({ ...log, series: page(n) });
      }
      const values = (await result.current.loadValues('', 0)).map((o) => o.value);
      expect(values).toHaveLength(10001);
      expect(values).not.toContain('0-999');
      expect(values).toEqual(expect.arrayContaining(['steady', '1-1', '10-999']));
    });
  });
});
