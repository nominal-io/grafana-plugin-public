import {
  Asset,
  DataScope,
  createBasicAsset,
  fetchAnyAssetByRid,
  fetchTags,
  getDataSourceRid,
  searchChannels,
  getSupportedScopeNames,
  getSupportedScopes,
  resolveDataSourceRids,
  searchAssets,
} from './api';

const VALID_RID = 'ri.scout.main.asset.abc-123';

const post = jest.fn();
const ds = { uid: 'test', resource: post };

beforeEach(() => {
  post.mockReset();
});

const scope = (name: string, dataSource: DataScope['dataSource']): DataScope => ({
  dataScopeName: name,
  dataSource,
});

const buildAsset = (overrides: Partial<Asset> = {}): Asset => ({
  ...createBasicAsset('ri.scout.main.asset.abc', 'Test Asset'),
  ...overrides,
});

describe('getDataSourceRid', () => {
  it('returns the dataset rid for type=dataset', () => {
    expect(getDataSourceRid({ type: 'dataset', dataset: 'ri.dataset.x' })).toBe('ri.dataset.x');
  });

  it('returns the connection rid for type=connection', () => {
    expect(getDataSourceRid({ type: 'connection', connection: 'ri.conn.x' })).toBe('ri.conn.x');
  });

  it('returns the logSet rid for type=logSet', () => {
    expect(getDataSourceRid({ type: 'logSet', logSet: 'ri.logset.x' })).toBe('ri.logset.x');
  });

  it('returns undefined for type=video (unsupported)', () => {
    expect(getDataSourceRid({ type: 'video' })).toBeUndefined();
  });
});

describe('getSupportedScopes / getSupportedScopeNames', () => {
  const supported = scope('ds1', { type: 'dataset', dataset: 'ri.dataset.a' });
  const connection = scope('ds2', { type: 'connection', connection: 'ri.conn.b' });
  const unsupported = scope('vid', { type: 'video' });

  it('keeps dataset/connection/logSet scopes and drops video', () => {
    const asset = buildAsset({ dataScopes: [supported, connection, unsupported] });
    expect(getSupportedScopes(asset)).toEqual([supported, connection]);
  });

  it('returns an empty array when no scopes are supported', () => {
    const asset = buildAsset({ dataScopes: [unsupported] });
    expect(getSupportedScopes(asset)).toEqual([]);
  });

  it('returns the names of supported scopes', () => {
    const asset = buildAsset({ dataScopes: [supported, connection, unsupported] });
    expect(getSupportedScopeNames(asset)).toEqual(['ds1', 'ds2']);
  });
});

describe('resolveDataSourceRids', () => {
  const dataset = scope('ds1', { type: 'dataset', dataset: 'ri.dataset.a' });
  const connection = scope('ds2', { type: 'connection', connection: 'ri.conn.b' });
  const video = scope('ds3', { type: 'video' });

  it('returns rids for all supported scopes when no filter is given', () => {
    const asset = buildAsset({ dataScopes: [dataset, connection] });
    expect(resolveDataSourceRids(asset)).toEqual(['ri.dataset.a', 'ri.conn.b']);
  });

  it('skips unsupported scope types (video) silently', () => {
    const asset = buildAsset({ dataScopes: [dataset, video, connection] });
    expect(resolveDataSourceRids(asset)).toEqual(['ri.dataset.a', 'ri.conn.b']);
  });

  it('filters by dataScopeName when provided', () => {
    const asset = buildAsset({ dataScopes: [dataset, connection] });
    expect(resolveDataSourceRids(asset, 'ds2')).toEqual(['ri.conn.b']);
  });

  it('returns an empty array when the filter matches nothing', () => {
    const asset = buildAsset({ dataScopes: [dataset, connection] });
    expect(resolveDataSourceRids(asset, 'nonexistent')).toEqual([]);
  });

  it('returns an empty array for an asset with no scopes', () => {
    expect(resolveDataSourceRids(buildAsset())).toEqual([]);
  });
});

describe('createBasicAsset', () => {
  it('creates an asset placeholder with empty collections', () => {
    const a = createBasicAsset('ri.scout.main.asset.x', 'Placeholder');
    expect(a).toEqual({
      rid: 'ri.scout.main.asset.x',
      title: 'Placeholder',
      labels: [],
      dataScopes: [],
    });
  });
});

describe('fetchAnyAssetByRid', () => {
  it('returns null for empty RID', async () => {
    const result = await fetchAnyAssetByRid(ds, '');
    expect(result).toBeNull();
    expect(post).not.toHaveBeenCalled();
  });

  it('returns null for RID not starting with "ri."', async () => {
    const result = await fetchAnyAssetByRid(ds, 'not-a-valid-rid');
    expect(result).toBeNull();
    expect(post).not.toHaveBeenCalled();
  });

  it('calls batch lookup endpoint with correct URL and payload', async () => {
    post.mockResolvedValue({});
    await fetchAnyAssetByRid(ds, VALID_RID);
    expect(post).toHaveBeenCalledWith('assets-by-rid', [VALID_RID]);
  });

  it('returns the asset when found with dataScopes', async () => {
    const asset = {
      rid: VALID_RID,
      title: 'Test Asset',
      labels: [],
      dataScopes: [{ dataScopeName: 'ds1', dataSource: { type: 'dataset' } }],
    };
    post.mockResolvedValue({ [VALID_RID]: asset });

    const result = await fetchAnyAssetByRid(ds, VALID_RID);
    expect(result).toEqual(asset);
  });

  it('returns null when RID is not in response map', async () => {
    post.mockResolvedValue({});

    const result = await fetchAnyAssetByRid(ds, VALID_RID);
    expect(result).toBeNull();
  });

  it('propagates API errors to caller', async () => {
    post.mockRejectedValue(new Error('Network error'));

    await expect(fetchAnyAssetByRid(ds, VALID_RID)).rejects.toThrow('Network error');
  });
});

describe('searchAssets', () => {
  it('sends only the text and keeps the assets with a supported scope', async () => {
    const supported = buildAsset({
      rid: 'ri.scout.main.asset.a',
      dataScopes: [scope('s', { type: 'dataset', dataset: 'ri.d' })],
    });
    const videoOnly = buildAsset({ rid: 'ri.scout.main.asset.b', dataScopes: [scope('v', { type: 'video' })] });
    post.mockResolvedValue({ results: [supported, videoOnly] });

    expect(await searchAssets(ds, 'test stand')).toEqual([supported]);
    expect(post).toHaveBeenCalledWith('search-assets', { searchText: 'test stand' });
  });
});

describe('searchChannels', () => {
  it('passes requestId so superseded channel searches can be cancelled', async () => {
    post.mockResolvedValue({ channels: [] });

    await searchChannels(ds, ['ri.dataset.a'], 'temp', {
      requestId: 'nominal-channel-options-1',
    });

    expect(post).toHaveBeenCalledWith(
      'channels',
      {
        dataSourceRids: ['ri.dataset.a'],
        searchText: 'temp',
      },
      'nominal-channel-options-1'
    );
  });
});

describe('tag lists', () => {
  const source = { sources: [{ datasetRid: 'ri.catalog.main.dataset.1' }], tagFilters: [], from: 1, to: 2 };

  it('drops hidden keys from the key list only', async () => {
    post.mockResolvedValue({ values: ['ASSET_RID', 'rack1', '_nominal_ingest_rid'] });

    expect((await fetchTags(ds, source)).values).toEqual(['rack1']);
    expect((await fetchTags(ds, { ...source, key: 'rack' })).values).toContain('ASSET_RID');
  });

  it('sorts keys and values naturally and passes the request through', async () => {
    post.mockResolvedValue({ values: ['rack10', 'rack2', 'Alpha', 'rack1'] });

    const keys = await fetchTags(ds, source, 'tag-keys-1');
    const values = await fetchTags(ds, { ...source, key: 'rack' }, 'tag-values-1');

    expect(keys.values).toEqual(['Alpha', 'rack1', 'rack2', 'rack10']);
    expect(values.values).toEqual(keys.values);
    expect(post).toHaveBeenNthCalledWith(1, 'tag-keys', source, 'tag-keys-1');
    expect(post).toHaveBeenNthCalledWith(2, 'tag-values', { ...source, key: 'rack' }, 'tag-values-1');
  });
});
