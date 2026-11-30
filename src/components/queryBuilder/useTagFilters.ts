import { useCallback, useEffect, useMemo, useRef } from 'react';
import { DataFrameType, type DataFrame, type ScopedVars, type TimeRange } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { HIDDEN_TAG_KEYS, type NominalQuery, type TagFilter } from '../../types';
import { fetchTagKeys, fetchTagValues, type TagSearchSource, type TagSource } from '../../utils/api';
import { interpolateTagFilters } from '../../utils/templateValues';
import { addTagFilterQuery, changeTagFilterQuery, removeTagFilterQuery } from './queryMutations';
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
}

export interface TagFilterModel {
  isLog: boolean;
  loadKeys: (searchText: string, row: number) => Promise<PickerOption[]>;
  loadValues: (searchText: string, row: number) => Promise<PickerOption[]>;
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
}: UseTagFiltersArgs): TagFilterModel {
  const requestIdRef = useRef(0);
  // The last fetched list of each picker and everything that determined it. Typing filters the list in memory.
  const listsRef = useRef(new Map<string, { listKey: string; list: Promise<string[]> }>());
  const backendRequestId = useMemo(() => `nominal-tag-filters-${++nextTagFiltersLoaderId}`, []);

  const from = range?.from.valueOf();
  const to = range?.to.valueOf();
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
    async (searchText: string, row: number, forKeys: boolean): Promise<PickerOption[]> => {
      const requestId = ++requestIdRef.current;
      const variables = dashboardVariableOptions(searchText);
      const rows = tagFilters ?? [];
      const valuesKey = rows[row] && getTemplateSrv().replace(rows[row].key, scopedVars);
      // A key list leaves out the keys other rows use.
      const taken = new Set(forKeys ? rows.filter((_, i) => i !== row).map((f) => f.key) : []);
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
      const search: TagSearchSource = {
        ...source,
        channel,
        // The row being edited does not narrow its own choices.
        tagFilters: interpolateTagFilters(
          rows.filter((_, i) => i !== row),
          scopedVars
        ),
        from,
        to,
      };
      const kind = forKeys ? 'keys' : 'values';
      const picker = `${kind}-${row}`;
      const listKey = JSON.stringify([datasourceUrl, kind, forKeys ? undefined : valuesKey, search]);
      const lists = listsRef.current;
      try {
        // Another picker may already hold the same list.
        let list = [...lists.values()].find((entry) => entry.listKey === listKey)?.list;
        if (!list) {
          const fetched = forKeys
            ? fetchTagKeys(datasourceUrl, search, `${backendRequestId}-${picker}`)
            : fetchTagValues(datasourceUrl, search, valuesKey, `${backendRequestId}-${picker}`);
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
    [backendRequestId, datasourceUrl, source, channel, scopedVars, from, to, tagFilters, labels]
  );

  const loadKeys = useCallback((searchText: string, row: number) => load(searchText, row, true), [load]);
  const loadValues = useCallback((searchText: string, row: number) => load(searchText, row, false), [load]);

  // A lookup that fails after unmount, or after the source, range or rows changed, is not reported.
  useEffect(
    () => () => {
      requestIdRef.current += 1;
    },
    [load]
  );

  return {
    isLog,
    loadKeys,
    loadValues,
    addRow: useCallback(() => onChange(addTagFilterQuery(query)), [onChange, query]),
    removeRow: useCallback((row: number) => onChange(removeTagFilterQuery(query, row)), [onChange, query]),
    changeRow: useCallback(
      (row: number, patch: Partial<TagFilter>) => onChange(changeTagFilterQuery(query, row, patch)),
      [onChange, query]
    ),
  };
}
