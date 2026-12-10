import { escapeStringForRegex, type ScopedVars } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { isRegexOperator, usedTagFilters, type TagFilter } from '../types';

/** Resolves variables in the text. A multi-value variable gives one entry per value. Values are joined with
 *  NUL rather than a comma so values that contain commas survive. */
export const expandTemplateValues = (text: string, scopedVars?: ScopedVars): string[] =>
  getTemplateSrv()
    .replace(text, scopedVars, (value: string | string[]) => [value].flat().join('\0'))
    .split('\0');

/** Formats a variable for a regex. A single value is taken as a pattern, as in the Prometheus and Loki data sources,
 *  so a variable can hold one. Several values become an alternation of escaped literals. */
export const formatRegexValue = (value: string | string[]): string => {
  if (!Array.isArray(value)) {
    return value;
  }
  const escaped = value.map(escapeStringForRegex);
  return escaped.length < 2 ? escaped[0] ?? '' : `(${escaped.join('|')})`;
};

export const interpolateRegex = (pattern: string, scopedVars?: ScopedVars): string =>
  getTemplateSrv().replace(pattern, scopedVars, formatRegexValue);

const VARIABLE_REFERENCE = /^(?:\$(\w+)|\$\{(\w+)(?::[^}]*)?\}|\[\[(\w+)(?::[^\]]*)?\]\])$/;

/** Whether the text is exactly one variable and that variable is set to All. A repeated panel's own value is
 *  never All. */
export const isAllSelected = (text: string, scopedVars?: ScopedVars): boolean => {
  const name = VARIABLE_REFERENCE.exec(text)?.slice(1).find(Boolean);
  if (!name || scopedVars?.[name]) {
    return false;
  }
  const variable = getTemplateSrv()
    .getVariables()
    .find((v) => v.name === name);
  return !!variable && 'current' in variable && [variable.current.value].flat().includes('$__all');
};

/** Resolves variables in each row's key and values, and a variable that resolves to nothing is dropped. A key
 *  that resolves to nothing stays as written, so the backend's error can name it. A regex row keeps its one
 *  pattern as a single value, so a multi-value variable becomes one alternation. A row without values is still
 *  being edited, and a `=` row whose only value is a variable set to All means no filter, as for ad hoc filters,
 *  so both are dropped. So is a regex row whose pattern resolves to nothing, like an empty search box. */
export const interpolateTagFilters = (rows: TagFilter[], scopedVars?: ScopedVars): TagFilter[] =>
  usedTagFilters(rows)
    .filter((row) => !(row.operator === '=' && row.values.length === 1 && isAllSelected(row.values[0], scopedVars)))
    .map((row) => ({
      ...row,
      key: getTemplateSrv().replace(row.key, scopedVars) || row.key,
      values: isRegexOperator(row.operator)
        ? [interpolateRegex(row.values[0] ?? '', scopedVars)].filter(Boolean)
        : row.values.flatMap((value) => expandTemplateValues(value, scopedVars).filter((v) => v || !value)),
    }))
    .filter((row) => !isRegexOperator(row.operator) || row.values.length);
