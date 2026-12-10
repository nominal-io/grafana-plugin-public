import type { ScopedVars } from '@grafana/data';
import { getTemplateSrv } from '@grafana/runtime';
import { usedTagFilters, type TagFilter } from '../types';

/** Resolves variables in the text. A multi-value variable gives one entry per value. Values are joined with
 *  NUL rather than a comma so values that contain commas survive. */
export const expandTemplateValues = (text: string, scopedVars?: ScopedVars): string[] =>
  getTemplateSrv()
    .replace(text, scopedVars, (value: string | string[]) => [value].flat().join('\0'))
    .split('\0');

const VARIABLE_REFERENCE = /^(?:\$(\w+)|\$\{(\w+)(?::[^}]*)?\}|\[\[(\w+)(?::[^\]]*)?\]\])$/;

/** Whether the text is exactly one variable and that variable is set to All. A repeated panel's own value is
 *  never All. */
const isAllSelected = (text: string, scopedVars?: ScopedVars): boolean => {
  const name = VARIABLE_REFERENCE.exec(text)?.slice(1).find(Boolean);
  if (!name || scopedVars?.[name]) {
    return false;
  }
  const variable = getTemplateSrv()
    .getVariables()
    .find((v) => v.name === name);
  return !!variable && 'current' in variable && [variable.current.value].flat().includes('$__all');
};

/** Resolves variables in each row's key and values, and values that resolve to nothing are dropped. A key that
 *  resolves to nothing stays as written, so the backend's error can name it. A row without values is still being
 *  edited, and a `=` row whose only value is a variable set to All means no filter, as for ad hoc filters, so both
 *  are dropped. */
export const interpolateTagFilters = (rows: TagFilter[], scopedVars?: ScopedVars): TagFilter[] =>
  usedTagFilters(rows)
    .filter((row) => !(row.operator === '=' && row.values.length === 1 && isAllSelected(row.values[0], scopedVars)))
    .map((row) => ({
      ...row,
      key: getTemplateSrv().replace(row.key, scopedVars) || row.key,
      values: row.values.flatMap((value) => expandTemplateValues(value, scopedVars)).filter(Boolean),
    }));
