import { useCallback, useEffect, useMemo, useRef } from 'react';
import { DataFrameType, type DataFrame, type ScopedVars, type TimeRange } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { HIDDEN_TAG_KEYS, type NominalQuery, type TagFilter } from '../../types';
import { fetchTags, type TagSearch, type TagSource } from '../../utils/api';
import { interpolateTagFilters } from '../../utils/templateValues';
import { addTagFilterQuery, changeSplitByQuery, changeTagFilterQuery, removeTagFilterQuery } from './queryMutations';
import { notifyError } from './notifyError';
import { dashboardVariableOptions } from './variableOptions';
import type { PickerOption } from './queryBuilderTypes';

interface UseTagFiltersArgs {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  datasourceUrl: string;
  /** The source to search, the same object until its values change. Undefined while the source or
   *  channel holds a variable that did not resolve. */
  source: TagSource | undefined;
  /** The channel after template variables are replaced. */
  channel: string;
  /** Log channels have no tag search, so their suggestions come from the labels of the last log frame. */
  isLog?: boolean;
  series?: DataFrame[];
  scopedVars?: ScopedVars;
  range?: TimeRange;
  /** The frames each split group produces: the number of aggregations, or 1 for string and LTTB queries. */
  seriesPerGroup?: number;
}

export interface TagFilterModel {
  isLog: boolean;
  seriesPerGroup: number;
  loadKeys: (searchText: string, row: number) => Promise<PickerOption[]>;
  loadValues: (searchText: string, row: number) => Promise<PickerOption[]>;
  /** Keys to split by. The query's filters do not narrow them, since a split can use a filtered key. */
  loadSplitKeys: (searchText: string) => Promise<PickerOption[]>;
  /** How many values a split key has among the series the filters keep. Zero when the key cannot be looked up. */
  countSplitValues: (key: string) => Promise<number>;
  changeSplitBy: (keys: string[]) => void;
  addRow: () => void;
  removeRow: (row: number) => void;
  changeRow: (row: number, patch: Partial<TagFilter>) => void;
}

let nextTagFiltersLoaderId = 0;

// The most values a log label key keeps suggested, the same as a tag search returns.
const maxLogLabelValues = 10000;

/** The values seen for each label key in the last log frame of the query. */
function logFrameLabels(series: DataFrame[] | undefined, refId: string): Map<string, Set<string>> {
  const frame = series?.filter((f) => f.refId === refId && f.meta?.type === DataFrameType.LogLines).pop();
  const labels = new Map<string, Set<string>>();
  for (const line of frame?.fields.find((f) => f.name === 'labels')?.values ?? []) {
    for (const [key, value] of Object.entries(line ?? {}).filter(([key]) => !HIDDEN_TAG_KEYS.includes(key))) {
      labels.set(key, (labels.get(key) ?? new Set()).add(String(value)));
    }
  }
  return labels;
}

export function useTagFilters({
  query,
  onChange,
  datasourceUrl,
  source,
  channel,
  isLog = false,
  series,
  scopedVars,
  range,
  seriesPerGroup = 1,
}: UseTagFiltersArgs): TagFilterModel {
  const requestIdRef = useRef(0);
  // The last fetched list of each picker and everything that determined it. Typing filters the list in memory.
  const listsRef = useRef(new Map<string, { listKey: string; list: Promise<string[]> }>());
  const backendRequestId = useMemo(() => `nominal-tag-filters-${++nextTagFiltersLoaderId}`, []);

  const from = range?.from.valueOf();
  const to = range?.to.valueOf();
  // The range as the time picker holds it. A relative range such as now-1h stays the same on every refresh, and an
  // absolute one keeps its times.
  const pickedRange =
    range && JSON.stringify([range.raw.from, range.raw.to].map((t) => (typeof t === 'string' ? t : t.valueOf())));
  const tagFilters = query.tagFilters;
  // Labels from earlier frames stay suggested, so a value that a row has since filtered out can still be picked.
  const seenLabelsRef = useRef({ scope: '', labels: new Map<string, Set<string>>() });
  const labels = useMemo(() => {
    if (!isLog) {
      return undefined;
    }
    const scope = JSON.stringify([query.refId, source, channel]);
    if (seenLabelsRef.current.scope !== scope) {
      seenLabelsRef.current = { scope, labels: new Map() };
    }
    const seen = seenLabelsRef.current.labels;
    for (const [key, values] of logFrameLabels(series, query.refId)) {
      const merged = [...new Set([...(seen.get(key) ?? []), ...values])];
      // Over the cap, the values seen first go, except those in the last frame.
      let excess = merged.length - maxLogLabelValues;
      seen.set(key, new Set(merged.filter((value) => values.has(value) || excess-- <= 0)));
    }
    return new Map(seen);
  }, [isLog, series, query.refId, source, channel]);

  const load = useCallback(
    async (
      searchText: string,
      row: number,
      kind: 'keys' | 'values' | 'splitKeys' | 'splitValues',
      splitKey = ''
    ): Promise<PickerOption[]> => {
      const requestId = ++requestIdRef.current;
      // A count of split values has no use for variable options.
      const variables = kind === 'splitValues' ? [] : dashboardVariableOptions(searchText);
      const forKeys = kind === 'keys' || kind === 'splitKeys';
      const rows = kind === 'splitKeys' ? [] : tagFilters ?? [];
      const keyToResolve = kind === 'splitValues' ? splitKey : rows[row]?.key;
      const valuesKey = keyToResolve && getTemplateSrv().replace(keyToResolve, scopedVars);
      // A key list leaves out the keys other rows use.
      const taken = new Set(kind === 'keys' ? rows.filter((_, i) => i !== row).map((f) => f.key) : []);
      const withVariables = (found: string[]) => [
        ...found
          .filter((v) => !taken.has(v) && v.toLowerCase().includes(searchText.toLowerCase()))
          .map((value) => ({ value })),
        ...variables,
      ];
      if (labels) {
        return withVariables(forKeys ? [...labels.keys()] : [...(labels.get(valuesKey ?? '') ?? [])]);
      }
      if (from === undefined || to === undefined || !source) {
        return variables;
      }
      if (!forKeys && (!valuesKey || valuesKey.includes('$'))) {
        return variables;
      }
      const search: TagSearch = {
        sources: [source],
        channel,
        // The row being edited does not narrow its own choices.
        tagFilters: interpolateTagFilters(
          rows.filter((_, i) => i !== row),
          scopedVars
        ),
        from,
        to,
        key: forKeys ? undefined : valuesKey,
      };
      // Each split key's count is its own picker, so counts run at once do not cancel each other.
      const picker = kind === 'splitValues' ? `${kind}-${splitKey}` : `${kind}-${row}`;
      // A count is keyed on the picked range rather than its times, so refreshes reuse it and picking another range
      // counts again. The extra element keeps count keys apart from list keys.
      const listKey = JSON.stringify(
        kind === 'splitValues'
          ? [datasourceUrl, { ...search, from: undefined, to: undefined }, pickedRange]
          : [datasourceUrl, search]
      );
      const lists = listsRef.current;
      try {
        // Another picker may already hold the same list.
        let list = [...lists.values()].find((entry) => entry.listKey === listKey)?.list;
        if (!list) {
          const fetched = fetchTags(datasourceUrl, search, `${backendRequestId}-${picker}`).then(
            (found) => found.values
          );
          fetched.catch(() => lists.forEach((entry, p) => entry.list === fetched && lists.delete(p)));
          list = fetched;
        }
        lists.set(picker, { listKey, list });
        return withVariables(await list);
      } catch {
        if (requestIdRef.current === requestId) {
          notifyError('Unable to load Nominal tags', 'Check the selected source and data source configuration.');
        }
        return variables;
      }
    },
    [backendRequestId, datasourceUrl, source, channel, scopedVars, from, to, pickedRange, tagFilters, labels]
  );

  const loadKeys = useCallback((searchText: string, row: number) => load(searchText, row, 'keys'), [load]);
  const loadValues = useCallback((searchText: string, row: number) => load(searchText, row, 'values'), [load]);
  const loadSplitKeys = useCallback((searchText: string) => load(searchText, -1, 'splitKeys'), [load]);
  // A count follows the source, channel, filters and picked range, not the range's times, so a refresh that moves
  // the range does not look the values up again.
  const loadRef = useRef(load);
  loadRef.current = load;
  const countSplitValues = useCallback(
    async (key: string) => (await loadRef.current('', -1, 'splitValues', key)).length,
    // The range's times are left out on purpose: the lookup reads the latest through the ref.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [backendRequestId, datasourceUrl, source, channel, scopedVars, pickedRange, tagFilters, labels]
  );

  // A count is kept only while its key stays selected, so a key dropped and added back is counted again.
  const splitKeys = JSON.stringify(query.splitByTags ?? []);
  useEffect(() => {
    const selected = new Set(JSON.parse(splitKeys) as string[]);
    for (const picker of [...listsRef.current.keys()]) {
      if (picker.startsWith('splitValues-') && !selected.has(picker.slice('splitValues-'.length))) {
        listsRef.current.delete(picker);
      }
    }
  }, [splitKeys]);

  // A lookup that fails after unmount, or after the source, range or rows changed, is not reported.
  useEffect(
    () => () => {
      requestIdRef.current += 1;
    },
    [load]
  );

  return {
    isLog,
    seriesPerGroup,
    loadKeys,
    loadValues,
    loadSplitKeys,
    countSplitValues,
    changeSplitBy: useCallback((keys: string[]) => onChange(changeSplitByQuery(query, keys)), [onChange, query]),
    addRow: useCallback(() => onChange(addTagFilterQuery(query)), [onChange, query]),
    removeRow: useCallback((row: number) => onChange(removeTagFilterQuery(query, row)), [onChange, query]),
    changeRow: useCallback(
      (row: number, patch: Partial<TagFilter>) => onChange(changeTagFilterQuery(query, row, patch)),
      [onChange, query]
    ),
  };
}
