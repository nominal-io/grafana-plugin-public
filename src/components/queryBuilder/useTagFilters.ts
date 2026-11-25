import { useCallback, useEffect, useMemo, useRef } from 'react';
import type { ScopedVars, TimeRange } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import type { NominalQuery, TagFilter } from '../../types';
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
  scopedVars?: ScopedVars;
  range?: TimeRange;
}

export interface TagFilterModel {
  loadKeys: (searchText: string, row: number) => Promise<PickerOption[]>;
  loadValues: (searchText: string, row: number) => Promise<PickerOption[]>;
  addRow: () => void;
  removeRow: (row: number) => void;
  changeRow: (row: number, patch: Partial<TagFilter>) => void;
}

let nextTagFiltersLoaderId = 0;

export function useTagFilters({
  query,
  onChange,
  datasourceUrl,
  source,
  channel,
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

  const load = useCallback(
    async (searchText: string, row: number, forKeys: boolean): Promise<PickerOption[]> => {
      const requestId = ++requestIdRef.current;
      const variables = dashboardVariableOptions(searchText);
      if (from === undefined || to === undefined || !source) {
        return variables;
      }
      const rows = tagFilters ?? [];
      const valuesKey = rows[row] && getTemplateSrv().replace(rows[row].key, scopedVars);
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
        const values = await list;
        const taken = forKeys ? new Set(rows.filter((_, i) => i !== row).map((f) => f.key)) : new Set<string>();
        const found = values
          .filter((v) => !taken.has(v) && v.toLowerCase().includes(searchText.toLowerCase()))
          .map((value) => ({ value }));
        return [...found, ...variables];
      } catch {
        if (requestIdRef.current === requestId) {
          notifyError('Unable to load Nominal tags', 'Check the selected source and data source configuration.');
        }
        return variables;
      }
    },
    [backendRequestId, datasourceUrl, source, channel, scopedVars, from, to, tagFilters]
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
