import { DataSourceJsonData } from '@grafana/data';
import { DataQuery } from '@grafana/schema';

export type SqlFormat = 'timeseries' | 'table' | 'logs';
export const QUERY_TYPE_COMPUTE = 'compute' as const;
export const QUERY_TYPE_SQL = 'sql' as const;
export const QUERY_TYPE_EVENTS = 'events' as const;

export type LogSearchMode = 'contains' | 'regex';

export type StructFieldType = 'numeric' | 'string';

export type TagFilterOperator = '=' | '!=' | '=~' | '!~';

/** One row of a tag filter. The regex operators use values[0] as the pattern. */
export interface TagFilter {
  key: string;
  operator: TagFilterOperator;
  values: string[];
}

export interface NominalQuery extends DataQuery {
  // A query reads from a dataset or an asset, not both. A dataset has no data scope.
  datasetRid?: string;
  assetRid?: string;
  // Narrows assetRid to one run's window. Alone, it names a run that has one asset.
  runRid?: string;
  channel?: string;
  dataScopeName?: string;
  channelDataType?: string;
  // Struct channels only. The field to read, such as `meta.span.max` or `items[0].value`, and its type.
  structFieldPath?: string;
  structFieldType?: StructFieldType;
  // Array channels only. The element to read, counted from 0, or a variable. Absent means 0.
  arrayIndex?: string;
  // Array channels only. Read every element, each as its own series, from the last array in each time bucket,
  // instead of arrayIndex.
  arrayAllElements?: boolean;

  // Bucket aggregations, or LTTB alone. Empty means MEAN. Numeric channels only.
  aggregations?: string[];

  // Rows are validated when the query runs, so a half-filled row can be saved.
  tagFilters?: TagFilter[];

  // Tag keys to return one series per value combination of. Numeric and string channels only.
  splitByTags?: string[];

  // Log channels only. A message search, as text or an RE2 pattern; absent mode means contains.
  logSearch?: string;
  logSearchMode?: LogSearchMode;

  // Saved dashboards may still hold the retired 'timeShift', 'decimation' or 'raw'; treat anything but SQL as Compute.
  queryType?: typeof QUERY_TYPE_COMPUTE | typeof QUERY_TYPE_SQL | typeof QUERY_TYPE_EVENTS;
  rawSql?: string;
  format?: SqlFormat;

  // Events (annotations). assetRids is derived from assetRid when the query runs.
  eventTypes?: string[];
  eventLabels?: string[];
  assetRids?: string[];
}

export const isDatasetQuery = (q?: Partial<NominalQuery>) => Boolean(q?.datasetRid?.trim());

export const isCompleteComputeQuery = (q?: Partial<NominalQuery>) =>
  Boolean(
    q?.channel?.trim() &&
      (isDatasetQuery(q) || ((q?.assetRid?.trim() || q?.runRid?.trim()) && q?.dataScopeName?.trim()))
  );

/** The longest array an All query reads, as the backend checks it. */
export const MAX_ARRAY_ELEMENTS = 256;

export const isArrayChannelType = (channelDataType?: string) =>
  channelDataType === 'double_array' || channelDataType === 'string_array';

/** The type of the values a query reads: its channel's type, for a struct channel the type of its field, and for an
 *  array channel the type of its elements. */
export const valueDataType = (q?: Partial<NominalQuery>) => {
  switch (q?.channelDataType) {
    case 'struct':
      return q.structFieldType ?? 'numeric';
    case 'double_array':
      return 'numeric';
    case 'string_array':
      return 'string';
  }
  return q?.channelDataType;
};

export const isRegexOperator = (operator: TagFilterOperator) => operator === '=~' || operator === '!~';

/** The label every log line carries for its channel. It is not a tag. */
export const NOMINAL_CHANNEL_LABEL = 'nominal.channel';

/** The label that names a series' aggregation when a query asks for several. It is not a tag. */
export const NOMINAL_AGGREGATION_LABEL = 'nominal.aggregation';

/** The most series a split query returns to a dashboard. */
export const MAX_SPLIT_SERIES = 500;

/** Tag keys the pickers never offer. A typed key is still accepted. */
export const HIDDEN_TAG_KEYS = [
  'ASSET_RID',
  'DATA_SCOPE',
  'RUN_RID',
  'NOMINAL_CHANNEL',
  '_nominal_ingest_rid',
  NOMINAL_CHANNEL_LABEL,
  NOMINAL_AGGREGATION_LABEL,
];

/** The rows a query uses. A row without values is still being edited, so it is ignored. */
export const usedTagFilters = (filters?: TagFilter[]): TagFilter[] =>
  (filters ?? []).filter((f) => f.values.length > 0);

// Aggregation enum values matching the API. Keep in sync with Go constants in pkg/plugin/aggregation.go.
export const AggregationType = {
  Mean: 'MEAN',
  Min: 'MIN',
  Max: 'MAX',
  Count: 'COUNT',
  Variance: 'VARIANCE',
  FirstPoint: 'FIRST_POINT',
  LastPoint: 'LAST_POINT',
  Lttb: 'LTTB',
} as const;

export type AggregationTypeValue = (typeof AggregationType)[keyof typeof AggregationType];

export const DEFAULT_AGGREGATIONS: AggregationTypeValue[] = [AggregationType.Mean];

// An explicit queryType wins, since switching modes can leave stale SQL text on the target. Without
// one (hand-written JSON), annotations with SQL text are SQL queries and the rest are event queries.
export const annotationMode = (target?: Partial<NominalQuery>): typeof QUERY_TYPE_EVENTS | typeof QUERY_TYPE_SQL => {
  if (target?.queryType === QUERY_TYPE_EVENTS || target?.queryType === QUERY_TYPE_SQL) {
    return target.queryType;
  }
  return target?.rawSql?.trim() ? QUERY_TYPE_SQL : QUERY_TYPE_EVENTS;
};

export const DEFAULT_QUERY: Partial<NominalQuery> = {
  queryType: QUERY_TYPE_COMPUTE,
};

export const DEFAULT_SQL = `SELECT $__timeGroup(ts) AS "time", channel, AVG(value) AS "value"
FROM points_double
WHERE dataset_rid = '<dataset-rid>'
  AND $__timeFilter(ts)
GROUP BY 1, 2
ORDER BY 1`;

export const LOGS_SQL_EXAMPLE = `SELECT ts, channel, message, args
FROM logs
WHERE dataset_rid = '<dataset-rid>'
  AND $__timeFilter(ts)
ORDER BY ts DESC
LIMIT 500`;

/**
 * These are options configured for each DataSource instance
 */
export interface NominalDataSourceOptions extends DataSourceJsonData {
  baseUrl?: string;
  workspaceRid?: string;
  path?: string; // Legacy support
  authMode?: 'apiKey' | 'oauth';
  oauthClientId?: string;
}

/**
 * Value that is used in the backend, but never sent over HTTP to the frontend
 */
export interface NominalSecureJsonData {
  apiKey?: string;
  oauthClientSecret?: string;
}

export type VariableQueryMode = 'catalog' | 'sql';

export interface NominalVariableQuery extends DataQuery {
  mode: VariableQueryMode;
  // A catalog pattern or SQL, depending on mode.
  query: string;
  // Grafana's legacy picker checks target for the dropdown search token.
  target?: string;
}

// Older dashboards store catalog queries as strings; provisioned queries may omit fields.
export function toVariableQuery(
  query: Partial<NominalVariableQuery> | string | null | undefined
): NominalVariableQuery {
  if (typeof query === 'string' || query == null) {
    return { refId: 'variable', mode: 'catalog', query: query ?? '' };
  }
  return {
    ...query,
    refId: query.refId ?? 'variable',
    mode: query.mode === 'sql' ? 'sql' : 'catalog',
    query: query.query ?? '',
  };
}

export const VARIABLE_SQL_EXAMPLE = `SELECT title AS __text, asset_rid AS __value
FROM assets
ORDER BY 1`;

export const ANNOTATION_SQL_EXAMPLE = `SELECT e.start_time AS "time",
       e.start_time + e.duration_seconds * INTERVAL '1' SECOND AS "timeEnd",
       e.name AS title,
       e.description AS text,
       e.type AS tags
FROM event_assets AS ea
JOIN events AS e ON ea.event_rid = e.event_rid
WHERE ea.asset_rid IN (\${asset:sqlstring})
  AND e.start_time <= $__timeTo()
  AND e.start_time + e.duration_seconds * INTERVAL '1' SECOND >= $__timeFrom()
ORDER BY e.start_time
LIMIT 1000`;
