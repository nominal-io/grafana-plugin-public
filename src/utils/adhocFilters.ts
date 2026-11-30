import type { AdHocVariableFilter, ScopedVars } from '@grafana/data';
import { NOMINAL_AGGREGATION_LABEL, NOMINAL_CHANNEL_LABEL, type TagFilter, type TagFilterOperator } from '../types';
import { interpolateTagFilters } from './templateValues';

const ALL_VALUE = '$__all';

const toRow = (filter: AdHocVariableFilter): TagFilter | undefined => {
  const { key, operator, value } = filter;
  const values = filter.values ?? [value];
  switch (operator) {
    case '=|':
      return values.includes(ALL_VALUE) ? undefined : { key, operator: '=', values };
    case '!=|': {
      const rest = values.filter((v) => v !== ALL_VALUE);
      return rest.length ? { key, operator: '!=', values: rest } : undefined;
    }
    default:
      return { key, operator: operator as TagFilterOperator, values: [value] };
  }
};

/** Maps ad hoc filters to tag filter rows with variables resolved. A filter is dropped when it matches everything
 *  or targets the log channel label or the aggregation label, which are not tags. Operators a channel does not support pass through
 *  unchanged, so the backend can name them when it leaves them out. */
export const adhocRows = (filters: AdHocVariableFilter[] = [], scopedVars?: ScopedVars): TagFilter[] => {
  const rows = interpolateTagFilters(
    filters.flatMap((f) => toRow(f) ?? []),
    scopedVars
  );
  return rows.filter(
    (r) =>
      ![NOMINAL_CHANNEL_LABEL, NOMINAL_AGGREGATION_LABEL].includes(r.key) &&
      !(r.operator === '=~' && r.values[0] === '.*')
  );
};
