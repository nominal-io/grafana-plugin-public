import React from 'react';
import { css } from '@emotion/css';
import type { GrafanaTheme2 } from '@grafana/data';
import { Combobox, Icon, IconButton, InlineLabel, MultiCombobox, Stack, useStyles2 } from '@grafana/ui';
import { isRegexOperator, MAX_SPLIT_SERIES, usedTagFilters, type TagFilter, type TagFilterOperator } from '../types';
import { CommitInput } from './CommitInput';
import type { TagFilterModel } from './queryBuilder/useTagFilters';

const OPERATOR_OPTIONS = (['=', '!='] as const).map((value) => ({ value }));
// Log channels also filter by regex pattern, which takes one value.
const LOG_OPERATOR_OPTIONS = [...OPERATOR_OPTIONS, ...(['=~', '!~'] as const).map((value) => ({ value }))];

// The single comboboxes take their accessible name from a label element, not from aria-label. MultiCombobox uses its placeholder.
const HiddenLabel = ({ id, children }: { id: string; children: string }) => (
  <span id={id} hidden>
    {children}
  </span>
);

function TagFilterRow({
  filter,
  row,
  model,
  children,
}: {
  filter: TagFilter;
  row: number;
  model: TagFilterModel;
  children?: React.ReactNode;
}) {
  const { isLog, loadKeys, loadValues, changeRow, removeRow } = model;
  const id = React.useId();
  const label = isLog ? 'Arg' : 'Tag';
  const keyOptions = React.useCallback((searchText: string) => loadKeys(searchText, row), [loadKeys, row]);
  const valueOptions = React.useCallback((searchText: string) => loadValues(searchText, row), [loadValues, row]);

  return (
    <Stack gap={1} direction="row" wrap alignItems="center" data-testid="tag-filter-row">
      <HiddenLabel id={`${id}-key`}>{`${label} key`}</HiddenLabel>
      <Combobox
        aria-labelledby={`${id}-key`}
        value={filter.key || null}
        options={keyOptions}
        onChange={(selection) => changeRow(row, { key: selection.value })}
        placeholder={`${label} key`}
        width="auto"
        minWidth={20}
        maxWidth={60}
        createCustomValue
        isClearable={false}
      />
      <HiddenLabel id={`${id}-operator`}>{`${label} operator`}</HiddenLabel>
      <Combobox
        aria-labelledby={`${id}-operator`}
        value={filter.operator}
        options={isLog ? LOG_OPERATOR_OPTIONS : OPERATOR_OPTIONS}
        onChange={(selection) => {
          const operator = selection.value as TagFilterOperator;
          // A regex takes one pattern, and a pattern is not a value of the other operators.
          const values = isRegexOperator(operator)
            ? filter.values.slice(0, 1)
            : isRegexOperator(filter.operator)
            ? []
            : undefined;
          changeRow(row, { operator, ...(values && { values }) });
        }}
        width={8}
        isClearable={false}
      />
      {isRegexOperator(filter.operator) ? (
        <CommitInput
          value={filter.values[0] ?? ''}
          onCommit={(pattern) => changeRow(row, { values: pattern ? [pattern] : [] })}
          placeholder="Regex pattern"
          aria-label={`${label} value pattern`}
          disabled={!filter.key}
          width={30}
        />
      ) : (
        <MultiCombobox
          value={filter.values}
          options={valueOptions}
          onChange={(selected) => changeRow(row, { values: selected.map((s) => s.value) })}
          placeholder={`${label} values`}
          disabled={!filter.key}
          width="auto"
          minWidth={30}
          maxWidth={100}
          createCustomValue
        />
      )}
      <IconButton name="times" tooltip={`Remove ${label.toLowerCase()} filter`} onClick={() => removeRow(row)} />
      {children}
    </Stack>
  );
}

const getStyles = (theme: GrafanaTheme2) => ({
  // Without rows, the add button sits at the height of a row so it lines up with the label.
  addOnly: css({ display: 'flex', alignItems: 'center', height: theme.spacing(theme.components.height.md) }),
  toggle: css({ border: 'none', cursor: 'pointer', gap: theme.spacing(0.5) }),
  summary: css({ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', maxWidth: '80ch' }),
  hint: css({ color: theme.colors.text.secondary }),
  warning: css({ color: theme.colors.warning.text, paddingLeft: theme.spacing(3.5) }),
  // Lines Split by up with the Filter by text, which follows the toggle's icon.
  indented: css({ paddingLeft: theme.spacing(3.5) }),
});

const LABEL_WIDTH = 15;

function TagFilterRows({ filters, model }: { filters: TagFilter[]; model: TagFilterModel }) {
  const styles = useStyles2(getStyles);
  const addButton = (
    <IconButton name="plus" tooltip={model.isLog ? 'Add arg filter' : 'Add tag filter'} onClick={model.addRow} />
  );
  return (
    <Stack gap={1} direction="column" data-testid="tag-filter-rows">
      {filters.length === 0 ? (
        <div className={styles.addOnly}>{addButton}</div>
      ) : (
        filters.map((filter, row) => (
          <TagFilterRow key={row} filter={filter} row={row} model={model}>
            {row === filters.length - 1 && addButton}
          </TagFilterRow>
        ))
      )}
    </Stack>
  );
}

const ToggleButton = (props: React.ComponentProps<'button'>) => <button type="button" {...props} />;

/** The tag filters, folded to one summary line until a query uses them. Expanded, the toggle is the first
 *  label, so the section adds no header of its own. */
export function TagSection({
  filters,
  splitKeys,
  model,
  canSplit = true,
}: {
  filters: TagFilter[];
  splitKeys: string[];
  model: TagFilterModel;
  /** False for a query that returns one series per array element, which has no Split by. */
  canSplit?: boolean;
}) {
  const styles = useStyles2(getStyles);
  const used = usedTagFilters(filters);
  // Log channels cannot split.
  const splits = canSplit && !model.isLog;
  const split = splits ? splitKeys.filter((key) => key.trim()) : [];
  const [open, setOpen] = React.useState(used.length > 0 || split.length > 0);
  if (!open) {
    const summary = [
      ...used.map((f) => `${f.key} ${f.operator} ${f.values.join(', ')}`),
      ...(split.length ? [`split by ${split.join(', ')}`] : []),
    ].join(' · ');
    return (
      <Stack direction="row" gap={1} alignItems="center">
        <InlineLabel
          as={ToggleButton}
          width={LABEL_WIDTH}
          className={styles.toggle}
          aria-expanded={false}
          onClick={() => setOpen(true)}
        >
          <Icon name="angle-right" />
          {model.isLog ? 'Args' : 'Tags'}
        </InlineLabel>
        <span className={summary ? styles.summary : styles.hint}>
          {summary || (splits ? 'Filter by · Split by' : 'Filter by')}
        </span>
      </Stack>
    );
  }
  return (
    <Stack direction="column" gap={1}>
      <Stack direction="row" gap={0.5} alignItems="flex-start">
        <InlineLabel
          as={ToggleButton}
          width={LABEL_WIDTH}
          className={styles.toggle}
          tooltip={model.isLog ? 'Keep log lines whose args match every row' : 'Keep series whose tags match every row'}
          aria-expanded
          onClick={() => setOpen(false)}
        >
          <Icon name="angle-down" />
          Filter by
        </InlineLabel>
        <TagFilterRows filters={filters} model={model} />
      </Stack>
      {splits && <SplitByTags keys={splitKeys} model={model} />}
    </Stack>
  );
}

function SplitByTags({ keys, model }: { keys: string[]; model: TagFilterModel }) {
  const styles = useStyles2(getStyles);
  const { countSplitValues, seriesPerGroup } = model;
  const [counts, setCounts] = React.useState<Record<string, number>>({});
  const keyList = JSON.stringify(keys);
  React.useEffect(() => {
    let current = true;
    const lookups = (JSON.parse(keyList) as string[]).map(async (key) => [key, await countSplitValues(key)] as const);
    Promise.all(lookups).then((found) => current && setCounts(Object.fromEntries(found)));
    return () => {
      current = false;
    };
  }, [keyList, countSplitValues]);
  const limit = Math.max(1, Math.floor(MAX_SPLIT_SERIES / seriesPerGroup));
  const warning = (key: string) =>
    seriesPerGroup > 1
      ? `${key} has more than ${limit} values. With ${seriesPerGroup} aggregations the split shows the first ${limit}; add a filter to narrow it.`
      : `${key} has more than ${limit} values. The split shows the first ${limit}; add a filter to narrow it.`;
  return (
    <Stack direction="column" gap={0.5}>
      <Stack direction="row" gap={0.5} alignItems="center">
        <InlineLabel
          width={LABEL_WIDTH}
          className={styles.indented}
          tooltip="Return one series for each combination of these tag values"
        >
          Split by
        </InlineLabel>
        <MultiCombobox
          value={keys}
          options={model.loadSplitKeys}
          onChange={(selected) => model.changeSplitBy(selected.map((s) => s.value))}
          placeholder="Tag keys"
          width="auto"
          minWidth={30}
          maxWidth={100}
          createCustomValue
        />
      </Stack>
      {keys
        .filter((key) => (counts[key] ?? 0) > limit)
        .map((key) => (
          <div key={key} className={styles.warning} role="alert">
            {warning(key)}
          </div>
        ))}
    </Stack>
  );
}
