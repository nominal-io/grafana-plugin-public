import React, { useSyncExternalStore } from 'react';
import { css, cx } from '@emotion/css';
import {
  Button,
  ClipboardButton,
  Combobox,
  RadioButtonGroup,
  InlineField,
  Input,
  Stack,
  MultiCombobox,
  useStyles2,
} from '@grafana/ui';
import { CoreApp, dateTimeFormat, type GrafanaTheme2, type QueryEditorProps, type TimeRange } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import type { DataQuery } from '@grafana/schema';
import type { DataSource } from '../datasource';
import {
  isArrayChannelType,
  isDatasetQuery,
  QUERY_TYPE_COMPUTE,
  QUERY_TYPE_SQL,
  type NominalDataSourceOptions,
  type NominalQuery,
} from '../types';
import { getSupportedScopeNames, type Dataset } from '../utils/api';
import { useNominalQueryBuilder } from './queryBuilder/useNominalQueryBuilder';
import type { SourceMode } from './queryBuilder/queryBuilderTypes';
import { isRunnable } from './queryBuilder/useAggregationRun';
import { toAggregationComboboxOptions, toChannelOption } from './queryBuilder/queryBuilderOptions';
import { SqlQueryEditor } from './SqlQueryEditor';
import { TagSection } from './TagFilterRows';
import { LogSearch } from './LogSearch';
import { StructField } from './StructField';
import { ArrayIndex } from './ArrayIndex';
import { ArrayLength, StructSample } from './ChannelSample';
import { useChannelSample } from './useChannelSample';
import { changeStructFieldQuery } from './queryBuilder/queryMutations';
import { interpolateTagFilters } from '../utils/templateValues';
import { NominalSignIn } from './NominalSignIn';

type Props = QueryEditorProps<DataSource, NominalQuery, NominalDataSourceOptions>;

const getStyles = (theme: GrafanaTheme2) => ({
  root: css({
    width: '100%',
    padding: theme.spacing(0.5),
  }),
  editorBox: (configComplete: boolean) =>
    css({
      padding: theme.spacing(1, 1.5),
      backgroundColor: theme.colors.background.primary,
      borderRadius: theme.shape.radius.default,
      border: `1px solid ${configComplete ? theme.colors.success.main : theme.colors.border.weak}`,
      marginBottom: theme.spacing(0.5),
      width: '100%',
    }),
  assetSummary: css({
    marginTop: theme.spacing(0.75),
    padding: theme.spacing(0.75, 1.25),
    backgroundColor: theme.colors.background.secondary,
    borderRadius: theme.shape.radius.default,
    fontSize: theme.typography.bodySmall.fontSize,
    border: `1px solid ${theme.colors.border.medium}`,
    color: theme.colors.text.maxContrast,
    lineHeight: theme.typography.bodySmall.lineHeight,
  }),
  summaryLabel: css({
    color: theme.colors.text.secondary,
  }),
  summaryPill: css({
    fontFamily: theme.typography.fontFamilyMonospace,
    color: theme.colors.text.primary,
    backgroundColor: theme.colors.background.canvas,
    padding: theme.spacing(0.25, 0.625),
    borderRadius: theme.shape.radius.default,
    marginLeft: theme.spacing(0.75),
    marginRight: theme.spacing(1),
    // A block box, so a long value stays inside the summary instead of running past its edge.
    display: 'inline-block',
    maxWidth: `calc(100% - ${theme.spacing(0.75)} - ${theme.spacing(1)})`,
    verticalAlign: 'middle',
    overflowWrap: 'anywhere',
  }),
  summaryName: css({
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  }),
  // The button is an unbreakable inline box, so a RID wider than the summary would run past its edge.
  ridButton: css({
    fontFamily: theme.typography.fontFamilyMonospace,
    maxWidth: '100%',
  }),
  ridText: css({
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  }),
  // The notice describes the options in the dataset menu, so it shows only while the menu is open: the Combobox
  // sets aria-expanded on its input, which must sit in the element directly before the notice.
  // Puts a row of a flex-wrap Stack on a line of its own, so the controls after it start a new line too.
  ownLine: css({ flexBasis: '100%' }),
  searchNotice: css({
    color: theme.colors.text.secondary,
    display: 'none',
    '*:has([aria-expanded="true"]) + &': { display: 'inline' },
  }),
  sourceHint: css({
    color: theme.colors.text.secondary,
  }),
  rangeWarning: css({
    color: theme.colors.warning.text,
  }),
  scopeCount: css({
    color: theme.colors.success.text,
    fontWeight: theme.typography.fontWeightMedium,
    marginLeft: theme.spacing(0.5),
  }),
});

function SourceSummary({
  label,
  name,
  rid,
  children,
}: {
  label: string;
  name: string;
  rid: string;
  children?: React.ReactNode;
}) {
  const styles = useStyles2(getStyles);
  return (
    <div className={styles.assetSummary}>
      <span className={styles.summaryLabel}>{label}:</span>
      <span className={cx(styles.summaryPill, styles.summaryName)} title={name}>
        {name}
      </span>
      <span className={styles.summaryLabel}>RID:</span>
      <ClipboardButton
        getText={() => rid}
        fill="text"
        size="sm"
        icon="copy"
        tooltip="Copy RID"
        className={styles.ridButton}
      >
        <span className={styles.ridText}>{rid}</span>
      </ClipboardButton>
      {children}
    </div>
  );
}

function DatasetDataRange({ dataset, range, timeZone }: { dataset: Dataset; range?: TimeRange; timeZone?: string }) {
  const styles = useStyles2(getStyles);
  const { startMs, endMs } = dataset;
  if (startMs === undefined || endMs === undefined) {
    return null;
  }
  const outside = range !== undefined && (range.to.valueOf() < startMs || range.from.valueOf() > endMs);
  return (
    <>
      <span className={styles.summaryLabel}>Data:</span>
      <span className={styles.summaryPill}>
        {dateTimeFormat(startMs, { timeZone })} to {dateTimeFormat(endMs, { timeZone })}
      </span>
      {outside && <span className={styles.rangeWarning}>No data in the selected time range</span>}
    </>
  );
}

const COMBOBOX_PROPS = { width: 'auto', minWidth: 30, maxWidth: 100, createCustomValue: true } as const;

// Snapping rewrites the dashboard's time range, which Explore does not have.
const SNAP_APPS: Array<CoreApp | undefined> = [CoreApp.Dashboard, CoreApp.PanelEditor];

function BuilderQueryEditor({
  query,
  onChange,
  onRunQuery,
  datasource,
  data,
  range,
  app,
  mode,
}: Props & { mode: SourceMode }) {
  const styles = useStyles2(getStyles);
  // Grafana's Combobox can repeat a selection the query already holds. In Explore
  // each onChange re-renders synchronously, so the repeats loop until React aborts
  // with error #185. Skip writes that would not change the query.
  const latestQuery = React.useRef(query);
  latestQuery.current = query;
  const onChangeIfChanged = React.useCallback(
    (next: NominalQuery) => {
      if (JSON.stringify(next) !== JSON.stringify(latestQuery.current)) {
        onChange(next);
      }
    },
    [onChange]
  );
  const timeRange = range ?? data?.timeRange;
  const timeZone = data?.request?.timezone;
  const { asset, run, dataset, channel, aggregation, tagFilters, source, search, configComplete } =
    useNominalQueryBuilder({
      query,
      onChange: onChangeIfChanged,
      onRunQuery,
      datasourceUrl: datasource.url,
      mode,
      timeZone,
      scopedVars: data?.request?.scopedVars,
      range: timeRange,
      series: data?.series,
    });

  const sample = useChannelSample({
    datasourceUrl: datasource.url,
    source: search.source,
    channel: search.channel,
    channelDataType: channel.channelDataType,
    tagFilters: interpolateTagFilters(query.tagFilters ?? [], data?.request?.scopedVars),
    range: timeRange,
  });
  const isStruct = Boolean(query?.channel) && channel.channelDataType === 'struct';
  const isArray = Boolean(query?.channel) && isArrayChannelType(channel.channelDataType);

  const aggregationOptions = React.useMemo(
    () => toAggregationComboboxOptions(aggregation.aggregationState.options),
    [aggregation.aggregationState.options]
  );

  return (
    <div className={styles.root}>
      <div className={styles.editorBox(configComplete)}>
        <Stack gap={1} direction="column">
          {mode === 'asset' && !query.assetRid && !query.runRid && (
            <span className={styles.sourceHint}>Pick an asset, a run, or both.</span>
          )}
          <Stack gap={1} direction="row" wrap alignItems="center" data-testid="query-editor-asset-scope-row">
            {mode === 'dataset' ? (
              <InlineField label="Dataset" labelWidth={8} invalid={!!dataset.datasetError} error={dataset.datasetError}>
                <Combobox
                  key="dataset"
                  id="nominal-query-dataset-picker"
                  value={dataset.datasetSelectValue}
                  options={dataset.datasetOptions}
                  onChange={(selection) => dataset.selectDataset(selection.value)}
                  placeholder="Search datasets or paste a RID..."
                  isClearable={false}
                  {...COMBOBOX_PROPS}
                  data-testid="dataset-combobox"
                />
              </InlineField>
            ) : (
              <InlineField label="Asset" labelWidth={8} invalid={!!asset.assetError} error={asset.assetError}>
                <Combobox
                  key="asset"
                  id="nominal-query-asset-picker"
                  value={asset.assetSelectValue}
                  options={asset.assetOptions}
                  onChange={(selection) => asset.selectAsset(selection?.value ?? '')}
                  placeholder={asset.assetPlaceholder ?? 'Search assets or paste a RID...'}
                  isClearable
                  {...COMBOBOX_PROPS}
                  data-testid="asset-combobox"
                />
              </InlineField>
            )}
            {mode === 'asset' && (
              <InlineField label="Run" labelWidth={8} invalid={!!run.runError} error={run.runError}>
                <Combobox
                  key="run"
                  id="nominal-query-run-picker"
                  value={run.runSelectValue}
                  options={run.runOptions}
                  onChange={(selection) => run.selectRun(selection?.value ?? '')}
                  placeholder={query.assetRid ? 'Any run' : 'Search runs or paste a RID...'}
                  isClearable
                  {...COMBOBOX_PROPS}
                  data-testid="run-combobox"
                />
              </InlineField>
            )}
            {mode === 'dataset' && dataset.searchTruncated && (
              <span className={styles.searchNotice}>More datasets may match. Refine your search.</span>
            )}

            {mode === 'asset' && source.complete && (
              <InlineField label="Data scope" labelWidth={12} loading={!asset.selectedAsset}>
                <Combobox
                  id="nominal-query-data-scope-picker"
                  value={query?.dataScopeName || ''}
                  onChange={(selection) => asset.selectDataScope(selection.value)}
                  options={asset.dataScopeOptions}
                  placeholder="Choose scope or use $variable..."
                  isClearable={false}
                  {...COMBOBOX_PROPS}
                  data-testid="data-scope-combobox"
                />
              </InlineField>
            )}
          </Stack>

          {source.complete && (
            <Stack gap={1} direction="row" wrap alignItems="center" data-testid="query-editor-channel-aggregation-row">
              {source.canSearchChannels && (
                <InlineField label="Channel" labelWidth={8}>
                  {/*
                    TODO: show the channel type with Combobox prefixIcon. On Grafana 12.4, Icon keeps
                    drawing its first glyph when the name changes while that SVG is still loading, as
                    it does when the type is inferred right after the editor opens.
                  */}
                  <Combobox
                    id="nominal-query-channel-picker"
                    key={source.channelPickerKey}
                    value={channel.channelSelectValue}
                    onChange={(selection) => channel.selectChannel(toChannelOption(selection))}
                    options={channel.channelOptions}
                    placeholder="Search for channel..."
                    isClearable={false}
                    {...COMBOBOX_PROPS}
                    data-testid="channel-combobox"
                  />
                </InlineField>
              )}

              {isStruct && (
                <div className={styles.ownLine}>
                  <StructField
                    query={query}
                    onChange={onChangeIfChanged}
                    failed={Boolean(data?.errors?.some((error) => error.refId === query.refId))}
                    sample={sample}
                  />
                </div>
              )}

              {isArray && (
                <div className={styles.ownLine}>
                  <Stack gap={0.5} direction="column">
                    <ArrayIndex query={query} onChange={onChangeIfChanged} sample={sample} />
                    <ArrayLength sample={sample} index={query.arrayIndex} all={query.arrayAllElements} />
                  </Stack>
                </div>
              )}

              {query?.channel && (
                <InlineField label="Aggregation(s)" tooltip={aggregation.aggregationState.tooltip}>
                  {aggregation.aggregationState.kind !== 'numeric' ? (
                    <Input
                      value={aggregation.aggregationState.value[0]}
                      disabled
                      readOnly
                      width={aggregation.aggregationState.kind === 'log' ? 12 : 10}
                    />
                  ) : (
                    <MultiCombobox
                      options={aggregationOptions}
                      value={aggregation.aggregationState.value}
                      onChange={aggregation.changeAggregations}
                      placeholder="Select aggregations..."
                      width="auto"
                      minWidth={40}
                      maxWidth={100}
                      data-testid="aggregation-multi-combobox"
                    />
                  )}
                </InlineField>
              )}
            </Stack>
          )}

          {source.complete && isStruct && sample.state && (
            <StructSample
              sample={sample}
              path={query.structFieldPath}
              timeZone={timeZone}
              onPick={(field) =>
                onChangeIfChanged(
                  changeStructFieldQuery(query, {
                    structFieldPath: field.path,
                    structFieldType: field.type === 'number' ? 'numeric' : 'string',
                  })
                )
              }
            />
          )}

          {source.complete && query?.channel && (
            <TagSection
              filters={query.tagFilters ?? []}
              splitKeys={query.splitByTags ?? []}
              model={tagFilters}
              canSplit={!(isArray && query.arrayAllElements)}
            />
          )}
          {source.complete && query?.channel && tagFilters.isLog && (
            <LogSearch query={query} onChange={onChangeIfChanged} />
          )}
        </Stack>

        {mode === 'asset' && asset.selectedAsset && (
          <SourceSummary label="Asset" name={asset.selectedAsset.title} rid={asset.selectedAsset.rid}>
            <span className={styles.summaryLabel}>Data Scopes:</span>
            <span className={styles.scopeCount}>{getSupportedScopeNames(asset.selectedAsset).length}</span>
          </SourceSummary>
        )}
        {mode === 'asset' && run.run && (
          <SourceSummary label="Run" name={`${run.run.title} #${run.run.runNumber}`} rid={run.run.rid}>
            <span className={styles.summaryLabel}>Window:</span>
            <span className={styles.summaryPill}>
              {dateTimeFormat(run.run.startMs, { timeZone })} to{' '}
              {run.run.endMs === undefined ? 'now' : dateTimeFormat(run.run.endMs, { timeZone })}
            </span>
            {SNAP_APPS.includes(app) && (
              <Button
                size="sm"
                variant="primary"
                icon="clock-nine"
                onClick={() => locationService.partial({ from: run.run!.startMs, to: run.run!.endMs ?? 'now' })}
              >
                Snap to run
              </Button>
            )}
          </SourceSummary>
        )}
        {mode === 'dataset' && dataset.selectedDataset && (
          <SourceSummary label="Dataset" name={dataset.selectedDataset.name} rid={dataset.selectedDataset.rid}>
            <DatasetDataRange dataset={dataset.selectedDataset} range={timeRange} timeZone={timeZone} />
          </SourceSummary>
        )}
      </div>
    </div>
  );
}

type QueryAPI = typeof QUERY_TYPE_COMPUTE | typeof QUERY_TYPE_SQL;

// Which API owns each query field. A field added to NominalQuery fails typecheck until it is listed here.
const FIELD_API = {
  datasetRid: QUERY_TYPE_COMPUTE,
  assetRid: QUERY_TYPE_COMPUTE,
  runRid: QUERY_TYPE_COMPUTE,
  channel: QUERY_TYPE_COMPUTE,
  dataScopeName: QUERY_TYPE_COMPUTE,
  channelDataType: QUERY_TYPE_COMPUTE,
  structFieldPath: QUERY_TYPE_COMPUTE,
  structFieldType: QUERY_TYPE_COMPUTE,
  arrayIndex: QUERY_TYPE_COMPUTE,
  arrayAllElements: QUERY_TYPE_COMPUTE,
  aggregations: QUERY_TYPE_COMPUTE,
  tagFilters: QUERY_TYPE_COMPUTE,
  splitByTags: QUERY_TYPE_COMPUTE,
  logSearch: QUERY_TYPE_COMPUTE,
  logSearchMode: QUERY_TYPE_COMPUTE,
  rawSql: QUERY_TYPE_SQL,
  format: QUERY_TYPE_SQL,
} satisfies Record<
  Exclude<keyof NominalQuery, keyof DataQuery | 'eventTypes' | 'eventLabels' | 'assetRids'>,
  QueryAPI
>;

const ownedBy = (api: QueryAPI) => (key: string) => FIELD_API[key as keyof typeof FIELD_API] === api;

// Fields a saved query can hold that the editor drops on the next edit: ones NominalQuery no longer has, and
// templateSources, structFieldPathSource and arrayIndexSource, which a query copied from a panel carries. They name
// the panel's variables for the fields as copied, so they are wrong once those fields change.
const DISCARDED_FIELDS = [
  'arrayIndexSource',
  'assetInputMethod',
  'buckets',
  'constant',
  'queryText',
  'structFieldPathSource',
  'templateSources',
  'templateVariables',
];
const isDiscarded = (key: string) => DISCARDED_FIELDS.includes(key);

// A field whose value is undefined was already removed, so it is not moved or restored.
function splitFields(query: NominalQuery, takes: (key: string) => boolean): [rest: NominalQuery, taken: Partial<NominalQuery>] {
  const taken = ([key]: [string, unknown]) => takes(key);
  const entries = Object.entries(query).filter(([, value]) => value !== undefined);
  return [Object.fromEntries(entries.filter((entry) => !taken(entry))) as NominalQuery, Object.fromEntries(entries.filter(taken))];
}

// The query's API and that API's field values, to tell whether a query is the one the editor last sent. Grafana
// adds its own fields (hide, datasource) and may reorder keys, so the whole query cannot be compared.
const ownedValues = (query: NominalQuery, api: QueryAPI) =>
  JSON.stringify([api, ...Object.entries(FIELD_API).map(([key, owner]) => (owner === api ? query[key as keyof typeof FIELD_API] : null))]);

// The alert rule editor merges onChange into its stored model, so a removed field must be sent as undefined there.
// Elsewhere it is left out: Explore would see the undefined field as a change and run the query again.
const removedFields = (fields: Partial<NominalQuery>, app?: CoreApp) =>
  app === CoreApp.UnifiedAlerting ? Object.fromEntries(Object.keys(fields).map((key) => [key, undefined])) : {};

export function QueryEditor(props: Props) {
  const { query, onChange, onRunQuery, app, datasource } = props;
  const activeAPI: QueryAPI = query.queryType === QUERY_TYPE_SQL ? QUERY_TYPE_SQL : QUERY_TYPE_COMPUTE;
  // Remounting the builder after sign-in reloads the asset, data scope and channel lookups that failed signed out.
  const { signIns } = useSyncExternalStore(datasource.subscribeOAuthState, datasource.getOAuthState);
  const inactiveAPI: QueryAPI = activeAPI === QUERY_TYPE_SQL ? QUERY_TYPE_COMPUTE : QUERY_TYPE_SQL;
  // Switching the source writes nothing, so the choice is held until the query's source changes: by a pick, or
  // because Explore replaced the query while the editor stayed mounted.
  const source = JSON.stringify([query.datasetRid, query.assetRid, query.runRid, query.dataScopeName]);
  const [held, setHeld] = React.useState<{ mode: SourceMode; source: string }>();
  const mode = held?.source === source ? held.mode : isDatasetQuery(query) ? 'dataset' : 'asset';
  React.useEffect(() => {
    if (held && held.source !== source) {
      setHeld(undefined);
    }
  }, [held, source]);

  // Fields of the API not in use, kept out of the saved query so a leftover such as assetRid '$asset' cannot
  // re-run a SQL panel, and restored on switching back. Explore can replace the query while the editor stays
  // mounted, so they are dropped once a query arrives that the editor did not send.
  const inactive = React.useRef<{ fields: Partial<NominalQuery>; sent: string }>(undefined);
  const latest = React.useRef(query);
  latest.current = query;
  const remembered = React.useCallback(
    () => (inactive.current?.sent === ownedValues(latest.current, activeAPI) ? inactive.current.fields : undefined),
    [activeAPI]
  );

  // Older saved queries can still hold the other API's fields. Move them out on the next edit rather than on load,
  // so opening the editor alone does not modify the dashboard.
  const onEdit = React.useCallback(
    (next: NominalQuery) => {
      const [current, discarded] = splitFields(next, isDiscarded);
      const [clean, stale] = splitFields(current, ownedBy(inactiveAPI));
      const fields = Object.keys(stale).length > 0 ? stale : remembered();
      inactive.current = fields && { fields, sent: ownedValues(clean, activeAPI) };
      // An edit can also leave out fields of the API in use, such as assetRid when a dataset is picked.
      const dropped = Object.fromEntries(
        Object.entries(latest.current).filter(([key]) => key in FIELD_API && !(key in clean))
      );
      onChange({ ...removedFields({ ...discarded, ...dropped, ...stale }, app), ...clean });
    },
    [activeAPI, inactiveAPI, app, onChange, remembered]
  );

  const onQueryAPIChange = (api: QueryAPI) => {
    if (api === activeAPI) {
      return;
    }
    const [current, discarded] = splitFields(query, isDiscarded);
    const [shared, leaving] = splitFields(current, ownedBy(activeAPI));
    const next = { ...remembered(), ...shared, queryType: api };
    inactive.current = { fields: leaving, sent: ownedValues(next, api) };
    const updated = { ...removedFields({ ...discarded, ...leaving }, app), ...next };
    onChange(updated);
    // The builder does not run on mount, so a complete Compute query restored from SQL is run here.
    if (api === QUERY_TYPE_COMPUTE && isRunnable(updated)) {
      onRunQuery();
    }
  };

  return (
    <Stack direction="column" gap={1}>
      <NominalSignIn datasource={datasource} onSignedIn={onRunQuery} />
      <Stack direction="row" gap={1} wrap>
        <InlineField
          label="Query API"
          labelWidth="auto"
          tooltip="Choose how this query reads Nominal data. Other queries can use either API on the same data source."
        >
          <RadioButtonGroup
            aria-label="Query API"
            value={activeAPI}
            options={[
              { label: 'Compute', value: QUERY_TYPE_COMPUTE },
              { label: 'SQL', value: QUERY_TYPE_SQL },
            ]}
            onChange={onQueryAPIChange}
          />
        </InlineField>
        {activeAPI === QUERY_TYPE_COMPUTE && (
          <InlineField label="Source" labelWidth="auto">
            <RadioButtonGroup
              aria-label="Source"
              value={mode}
              options={[
                { label: 'Asset | Run', value: 'asset' },
                { label: 'Dataset', value: 'dataset' },
              ]}
              onChange={(picked: SourceMode) => setHeld({ mode: picked, source })}
            />
          </InlineField>
        )}
      </Stack>
      {activeAPI === QUERY_TYPE_SQL ? (
        <SqlQueryEditor query={query} onChange={onEdit} onRunQuery={onRunQuery} />
      ) : (
        <BuilderQueryEditor key={signIns} {...props} onChange={onEdit} mode={mode} />
      )}
    </Stack>
  );
}
