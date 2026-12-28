import React from 'react';
import { css } from '@emotion/css';
import { dateTimeFormat, type GrafanaTheme2 } from '@grafana/data';
import { Button, IconButton, Input, Spinner, Stack, Text, useStyles2 } from '@grafana/ui';
import { MAX_ARRAY_ELEMENTS } from '../types';
import type { ChannelSampleModel, SampleState } from './useChannelSample';

export interface SampleField {
  /** The path in the Field grammar: keys joined by dots, [n] for array elements. */
  path: string;
  value: unknown;
  type: 'number' | 'string' | 'boolean';
}

/** Lists the leaf values of a struct sample with their paths, in the sample's key order. */
export function sampleFields(value: unknown, path = ''): SampleField[] {
  if (Array.isArray(value)) {
    return value.flatMap((element, i) => sampleFields(element, `${path}[${i}]`));
  }
  if (value !== null && typeof value === 'object') {
    return Object.entries(value).flatMap(([key, child]) => sampleFields(child, path ? `${path}.${key}` : key));
  }
  const type = typeof value === 'number' ? 'number' : typeof value === 'boolean' ? 'boolean' : 'string';
  return [{ path, value, type }];
}

const getStyles = (theme: GrafanaTheme2) => ({
  panel: css({
    maxWidth: 640,
    border: `1px solid ${theme.colors.border.weak}`,
    borderRadius: theme.shape.radius.default,
    backgroundColor: theme.colors.background.secondary,
  }),
  section: css({
    padding: theme.spacing(0.75, 1),
    '& + &': { borderTop: `1px solid ${theme.colors.border.weak}` },
  }),
  list: css({
    maxHeight: 260,
    overflowY: 'auto',
    margin: 0,
    padding: 0,
    listStyle: 'none',
    borderTop: `1px solid ${theme.colors.border.weak}`,
  }),
  // Path first, then value and type. On a narrow editor the value and type wrap onto a second line.
  row: css({
    all: 'unset',
    boxSizing: 'border-box',
    width: '100%',
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'baseline',
    columnGap: theme.spacing(1.5),
    padding: theme.spacing(0.5, 1),
    cursor: 'pointer',
    fontSize: theme.typography.bodySmall.fontSize,
    '&:hover, &:focus-visible': { backgroundColor: theme.colors.action.hover },
    '&:focus-visible': { outline: `2px solid ${theme.colors.primary.main}`, outlineOffset: -2 },
    '&[aria-current="true"]': {
      backgroundColor: theme.colors.primary.transparent,
      boxShadow: `inset 3px 0 0 ${theme.colors.primary.main}`,
    },
  }),
  path: css({
    flex: '1 1 16em',
    minWidth: 0,
    fontFamily: theme.typography.fontFamilyMonospace,
    overflowWrap: 'anywhere',
  }),
  detail: css({ flex: '0 1 224px', minWidth: 0, marginLeft: 'auto', display: 'flex', gap: theme.spacing(1.5) }),
  value: css({
    flex: 1,
    minWidth: 0,
    fontFamily: theme.typography.fontFamilyMonospace,
    color: theme.colors.text.secondary,
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  }),
  type: css({ flex: '0 0 64px', color: theme.colors.text.secondary, textAlign: 'right' }),
  footer: css({ borderTop: `1px solid ${theme.colors.border.weak}` }),
});

/** Shows or hides the sample. While it loads, the button cancels it. */
export function SampleButton({ sample, show, hide }: { sample: ChannelSampleModel; show: string; hide: string }) {
  const { state } = sample;
  return (
    <Button
      variant="secondary"
      disabled={!sample.canLoad}
      tooltip={sample.canLoad ? undefined : 'Resolve the dashboard variables to load a sample.'}
      onClick={state ? sample.close : sample.load}
    >
      {!state ? show : state.status === 'loading' ? 'Cancel' : hide}
    </Button>
  );
}

/** The sample, once one with a value arrived. */
const loaded = (state?: SampleState) =>
  state?.status === 'done' && state.sample.time !== undefined ? state.sample : undefined;

/** The loading, error or empty state. */
function PendingText({ state }: { state: SampleState }) {
  if (state.status === 'loading') {
    return (
      <Stack gap={1} alignItems="center">
        <Spinner inline />
        <Text variant="bodySmall">Loading the latest value…</Text>
      </Stack>
    );
  }
  return (
    <Text variant="bodySmall" color={state.status === 'error' ? 'error' : undefined}>
      {state.status === 'error' ? state.message : 'No value in this time range. Widen the time range and try again.'}
    </Text>
  );
}

const CloseButton = ({ sample }: { sample: ChannelSampleModel }) => (
  <IconButton name="times" size="sm" aria-label="Close sample" onClick={sample.close} />
);

/** One bordered line of sample text with a close button. */
function SampleLine({ sample, children }: { sample: ChannelSampleModel; children: React.ReactNode }) {
  const styles = useStyles2(getStyles);
  return (
    <div className={styles.panel}>
      <div className={styles.section}>
        <Stack justifyContent="space-between" alignItems="center">
          {children}
          <CloseButton sample={sample} />
        </Stack>
      </div>
    </div>
  );
}

/** The latest value of a struct channel as a list of fields. Clicking a field picks it. Render it only while a
 *  sample is shown, so the filter starts empty each time. */
export function StructSample({
  sample,
  path,
  timeZone,
  onPick,
}: {
  sample: ChannelSampleModel;
  path?: string;
  timeZone?: string;
  onPick: (field: SampleField) => void;
}) {
  const styles = useStyles2(getStyles);
  const [filter, setFilter] = React.useState('');
  const { state } = sample;
  const done = loaded(state);
  const fields = React.useMemo(() => (done ? sampleFields(done.value) : []), [done]);
  if (!state) {
    return null;
  }
  if (!done) {
    return (
      <SampleLine sample={sample}>
        <PendingText state={state} />
      </SampleLine>
    );
  }
  const close = <CloseButton sample={sample} />;
  const needle = filter.toLowerCase();
  const shown = fields.filter((field) => field.path.toLowerCase().includes(needle));
  return (
    <div className={styles.panel}>
      <div className={styles.section}>
        <Stack gap={1} alignItems="center" wrap>
          <Text variant="bodySmall" weight="medium">
            Latest value
          </Text>
          <Text variant="bodySmall" color="secondary">
            {dateTimeFormat(done.time!, { timeZone, format: 'YYYY-MM-DD HH:mm:ss.SSS' })}
          </Text>
          <Stack flex={1} justifyContent="flex-end">
            {close}
          </Stack>
        </Stack>
      </div>
      <div className={styles.section}>
        <Input
          placeholder="Filter fields"
          aria-label="Filter fields"
          value={filter}
          onChange={(event) => setFilter(event.currentTarget.value)}
        />
      </div>
      <ul className={styles.list} aria-label="Fields">
        {shown.map((field, i) => (
          // Paths can repeat: the key a.b and the nested keys a and b give the same path.
          <li key={`${i}:${field.path}`}>
            <button
              type="button"
              className={styles.row}
              aria-current={field.path === path}
              onClick={() => onPick(field)}
            >
              <span className={styles.path}>{field.path}</span>
              <span className={styles.detail}>
                <span className={styles.value}>{JSON.stringify(field.value)}</span>
                <span className={styles.type}>{field.type}</span>
              </span>
            </button>
          </li>
        ))}
      </ul>
      {shown.length === 0 && (
        <div className={styles.section}>
          <Text variant="bodySmall" color="secondary">
            {fields.length ? 'No fields match.' : 'This value has no fields.'}
          </Text>
        </div>
      )}
      <div className={`${styles.section} ${styles.footer}`}>
        <Stack direction="column" gap={0.25}>
          <Text variant="bodySmall" color="secondary">
            Click a field to use it. Fields missing from this value aren&apos;t listed.
          </Text>
          {done.truncated && (
            <Text variant="bodySmall" color="secondary">
              Long arrays show their first 16 elements, and large values stop at 1,000 fields.
            </Text>
          )}
        </Stack>
      </div>
    </div>
  );
}

const lengthText = (length: number) =>
  length === 0
    ? 'Latest value has no elements.'
    : `Latest value has ${length} ${length === 1 ? 'element' : 'elements'} (indices 0 to ${length - 1}).`;

/** The length of the latest array, with a warning when the index is past its end or the array is too long to read
 *  with All. */
export function ArrayLength({ sample, index, all }: { sample: ChannelSampleModel; index?: string; all?: boolean }) {
  const { state } = sample;
  if (!state) {
    return null;
  }
  const done = loaded(state);
  if (!done) {
    return (
      <SampleLine sample={sample}>
        <PendingText state={state} />
      </SampleLine>
    );
  }
  const length = done.length ?? 0;
  const at = index?.trim() || '0';
  // A $variable index is not checked.
  const past = !all && /^\d+$/.test(at) && Number(at) >= length;
  return (
    <SampleLine sample={sample}>
      <Stack gap={1} alignItems="center" wrap>
        <Text variant="bodySmall">{lengthText(length)}</Text>
        {past && (
          <Text variant="bodySmall" color="warning">
            Index {at} is past the end.
          </Text>
        )}
        {length > MAX_ARRAY_ELEMENTS && (
          <Text variant="bodySmall" color="warning">
            Too long for All mode, which reads up to {MAX_ARRAY_ELEMENTS} elements.
          </Text>
        )}
      </Stack>
    </SampleLine>
  );
}
