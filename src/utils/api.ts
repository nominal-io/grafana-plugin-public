import { dateTimeFormat, TimeRange } from '@grafana/data';
import { getBackendSrv } from '@grafana/runtime';
import resourceRoutes from '../resourceRoutes.json';
import { naturalCompare } from './naturalCompare';
import { HIDDEN_TAG_KEYS, TagFilter } from '../types';

// Grafana Enterprise and Cloud can cache resource responses per data source, shared by every user. With Nominal
// sign-in, responses depend on who is signed in, so those data sources skip Grafana's cache on resource calls.
export const noCacheHeaders = { 'X-Cache-Skip': 'true' };

// Resource URLs of data sources that use Nominal sign-in, added by each DataSource as it is created. A URL is
// never removed, so an older instance from before a switch to sign-in cannot turn the skip off.
const signInUrls = new Set<string>();

export const markUsesSignIn = (datasourceUrl: string) => {
  signInUrls.add(datasourceUrl);
};

/** Posts to one of the data source's resource routes. */
export const post = <T = any>(datasourceUrl: string, route: string, body: unknown, requestId?: string) =>
  getBackendSrv().post<T>(`${datasourceUrl}/${route}`, body, {
    requestId,
    ...(signInUrls.has(datasourceUrl) && { headers: noCacheHeaders }),
  });

/** The plugin backend's own message for a request it rejected, or the fallback. */
export const badRequestMessage = (error: unknown, fallback: string): string => {
  const { status, data } = (error ?? {}) as { status?: number; data?: { error?: unknown } };
  return status === 400 && typeof data?.error === 'string' ? data.error : fallback;
};

export type WeakTimestampType = 'ABSOLUTE' | 'RELATIVE' | 'PENDING' | 'UNKNOWN';

export interface Duration {
  seconds: number;
  nanos: number;
  picos?: number;
}

export type DataSource =
  | { type: 'dataset'; dataset: string }
  | { type: 'connection'; connection: string }
  | { type: 'logSet'; logSet: string }
  | { type: 'video'; video: string };

export interface DataScope {
  dataScopeName: string;
  dataSource: DataSource;
  offset?: Duration;
  timestampType: WeakTimestampType;
  seriesTags: Record<string, string>;
}

export interface Asset {
  rid: string;
  title: string;
  description?: string;
  labels: string[];
  dataScopes: DataScope[];
  properties: Record<string, string>;
  createdBy?: string;
  createdAt?: string;
  updatedAt?: string;
}

export interface Channel {
  name: string;
  dataSource: string;
  description: string;
  // May be empty string when upstream metadata is absent (treated as numeric).
  dataType: string;
}

interface SearchChannelsOptions {
  requestId?: string;
  /** Return only channels whose names contain searchText, for looking up one channel by name. */
  exactMatch?: boolean;
}

/** Data source types that support channel queries */
export const SUPPORTED_DATA_SOURCE_TYPES = ['dataset', 'connection', 'logSet'];

/** Returns the asset's dataScopes whose dataSource type is queryable by this plugin. */
export const getSupportedScopes = (asset: Asset): DataScope[] =>
  asset.dataScopes.filter((s) => SUPPORTED_DATA_SOURCE_TYPES.includes(s.dataSource.type));

/** Returns the dataScopeNames for the asset's supported scopes. */
export const getSupportedScopeNames = (asset: Asset): string[] =>
  getSupportedScopes(asset).map((s) => s.dataScopeName);

/** Returns the rid for a data source, or undefined if the type is unsupported. */
export const getDataSourceRid = (ds: DataSource): string | undefined => {
  if (ds.type === 'dataset') {
    return ds.dataset;
  }
  if (ds.type === 'connection') {
    return ds.connection;
  }
  if (ds.type === 'logSet') {
    return ds.logSet;
  }
  return undefined;
};

/** Collects data source RIDs from an asset's dataScopes, optionally filtered to a single scope. */
export const resolveDataSourceRids = (asset: Asset, dataScopeName?: string): string[] => {
  const scopes = asset.dataScopes.filter(
    (scope) => !dataScopeName || scope.dataScopeName === dataScopeName
  );
  const rids: string[] = [];
  for (const scope of scopes) {
    const rid = getDataSourceRid(scope.dataSource);
    if (rid) {
      rids.push(rid);
    }
  }
  return rids;
};

/** Creates a minimal asset placeholder when the actual asset can't be fetched.
 *  dataScopes is intentionally empty — we don't fabricate scope data. */
export const createBasicAsset = (rid: string, title: string): Asset => ({
  rid,
  title,
  labels: [],
  dataScopes: [],
  properties: {},
});

/** Fetches assets by exact RID, in the order asked. Unknown RIDs are skipped. */
export const fetchAssetsByRid = async (datasourceUrl: string, rids: string[]): Promise<Asset[]> => {
  const response = await post(datasourceUrl, resourceRoutes.assetsByRid, rids);
  return rids.flatMap((rid) => response?.[rid] ?? []);
};

/** Fetches a single asset by its exact RID, including assets without supported data scopes. */
export const fetchAnyAssetByRid = async (datasourceUrl: string, rid: string): Promise<Asset | null> => {
  if (!rid || !rid.startsWith('ri.')) {
    return null;
  }

  return (await fetchAssetsByRid(datasourceUrl, [rid]))[0] ?? null;
};

/** Searches all assets, including those without supported data scopes. */
export const searchAllAssets = async (datasourceUrl: string, searchText: string): Promise<Asset[]> => {
  const response = await post(datasourceUrl, resourceRoutes.searchAssets, {
    query: {
      searchText: searchText || '',
      type: 'searchText',
    },
    sort: {
      field: 'CREATED_AT',
      isDescending: false,
    },
    pageSize: 50,
  });

  return response?.results ?? [];
};

/** Searches assets, returning only those with at least one supported-type dataScope. */
export const searchAssets = async (datasourceUrl: string, searchText: string): Promise<Asset[]> =>
  (await searchAllAssets(datasourceUrl, searchText)).filter((asset) => getSupportedScopes(asset).length > 0);

/** Returns up to 100 event labels matching the text, most used first. */
export const searchEventLabels = async (datasourceUrl: string, text: string): Promise<string[]> => {
  const response = await post(datasourceUrl, resourceRoutes.eventLabels, { q: text });
  return response?.labels ?? [];
};

/** Searches channels for the given data source RIDs. Returns raw channel objects;
 *  callers are responsible for mapping to their display shape. */
export const searchChannels = async (
  datasourceUrl: string,
  dataSourceRids: string[],
  searchText: string,
  options: SearchChannelsOptions = {}
): Promise<Channel[]> => {
  if (dataSourceRids.length === 0) {
    return [];
  }
  const requestBody = {
    dataSourceRids,
    searchText,
    ...(options.exactMatch && { exactMatch: true }),
  };
  const response = await post(datasourceUrl, resourceRoutes.channels, requestBody, options.requestId);
  return response?.channels ?? [];
};

export interface Dataset {
  rid: string;
  name: string;
  startMs?: number;
  endMs?: number;
}

/**
 * Searches datasets, most recently ingested first. `truncated` means more datasets may match;
 * `partial` means a later page failed, so the list stopped early.
 */
export const searchDatasets = async (
  datasourceUrl: string,
  searchText: string,
  maxResults?: number,
  requestId?: string
): Promise<{ datasets: Dataset[]; truncated: boolean; partial: boolean }> => {
  const response = await post(
    datasourceUrl,
    resourceRoutes.datasets,
    { searchText: searchText || '', maxResults },
    requestId
  );
  return response ?? { datasets: [], truncated: false, partial: false };
};

/** Fetches datasets by exact RID. Unknown RIDs are skipped. */
export const fetchDatasetsByRid = async (datasourceUrl: string, rids: string[]): Promise<Dataset[]> => {
  const response = await post(datasourceUrl, resourceRoutes.datasetsByRid, { rids });
  return response ?? [];
};

export interface RunItem {
  rid: string;
  title: string;
  runNumber: number;
  startMs: number;
  /** Absent while the run is open. */
  endMs?: number;
  assetRids: string[];
}

/** Searches runs, newest start first, at most 500. No assets means every run in the workspace. */
export const searchRuns = async (
  datasourceUrl: string,
  request: { assetRids?: string[]; searchText?: string },
  requestId?: string
): Promise<RunItem[]> => {
  const response = await post(datasourceUrl, resourceRoutes.runs, request, requestId);
  return response ?? [];
};

/** Fetches runs by exact RID. Unknown or hidden runs are skipped. */
export const fetchRunsByRid = async (datasourceUrl: string, rids: string[]): Promise<RunItem[]> => {
  const response = await post(datasourceUrl, resourceRoutes.runsByRid, { rids });
  return response ?? [];
};

/** How a run appears in a picker: its title and start in the given time zone. */
export const formatRunLabel = ({ title, startMs }: RunItem, timeZone?: string): string =>
  `${title} · ${dateTimeFormat(startMs, { format: 'YYYY-MM-DD HH:mm', timeZone })}`;

/** Names a source like a query does. */
export interface TagSource {
  assetRid?: string;
  runRid?: string;
  dataScopeName?: string;
  datasetRid?: string;
}

/** Searches the tags of the series that all the sources hold. Rows that are not `=` or `!=`, or are
 *  incomplete, are ignored. `from` and `to` are epoch milliseconds, as `TimeRange.from.valueOf()` gives. */
export interface TagSearch {
  sources: TagSource[];
  channel?: string;
  tagFilters: TagFilter[];
  from: number;
  to: number;
  /** Lists this key's values instead of the keys. */
  key?: string;
}

/** The values found in the sources that could be searched. `failedSources` counts the others and
 *  `error` describes the first failure. */
export interface TagList {
  values: string[];
  totalSources: number;
  failedSources?: number;
  error?: string;
}

const DEFAULT_TAG_RANGE_MS = 30 * 24 * 60 * 60 * 1000;

/** The time window for a tag search: the given range, or the last 30 days when there is none. */
export const tagSearchRange = (range?: TimeRange) => {
  const to = range ? range.to.valueOf() : Date.now();
  return { from: range ? range.from.valueOf() : to - DEFAULT_TAG_RANGE_MS, to };
};

/** Lists the tag keys, or the values of `search.key`, across the sources' series, sorted naturally. A key list
 *  leaves out the hidden keys. */
export const fetchTags = async (datasourceUrl: string, search: TagSearch, requestId?: string): Promise<TagList> => {
  const forKeys = search.key === undefined;
  const route = forKeys ? resourceRoutes.tagKeys : resourceRoutes.tagValues;
  const list = await post<TagList>(datasourceUrl, route, search, requestId);
  const values = forKeys ? list.values.filter((k) => !HIDDEN_TAG_KEYS.includes(k)) : list.values;
  return { ...list, values: values.sort(naturalCompare) };
};

/** Asks for the latest value of a struct or array channel, read from the same source and tag filters as the query.
 *  `from` and `to` are epoch milliseconds. */
export interface ChannelSampleRequest {
  source: TagSource;
  channel: string;
  channelDataType: string;
  tagFilters: TagFilter[];
  from: number;
  to: number;
}

/** Empty when the range holds no value. A struct sample has `value`, cut short when `truncated` is set; an array
 *  sample has only `length`. `time` is epoch milliseconds. */
export interface ChannelSample {
  time?: number;
  value?: unknown;
  length?: number;
  truncated?: boolean;
}

/** Unsubscribing cancels the request. */
export const fetchChannelSample = (datasourceUrl: string, request: ChannelSampleRequest) =>
  getBackendSrv().fetch<ChannelSample>({
    method: 'POST',
    url: `${datasourceUrl}/${resourceRoutes.channelSample}`,
    data: request,
    showErrorAlert: false,
  });
