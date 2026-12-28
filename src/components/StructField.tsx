import React from 'react';
import { RadioButtonGroup } from '@grafana/ui';
import type { NominalQuery, StructFieldType } from '../types';
import { SampleButton } from './ChannelSample';
import type { ChannelSampleModel } from './useChannelSample';
import { CommitInput } from './CommitInput';
import { InputRow } from './InputRow';
import { changeStructFieldQuery } from './queryBuilder/queryMutations';

const TYPE_OPTIONS: Array<{ label: string; value: StructFieldType }> = [
  { label: 'Numeric', value: 'numeric' },
  { label: 'String', value: 'string' },
];

// Keys and [n] indices with a dot or nothing between them. A key is any run of characters other than `.`, `[` and `]`.
const VALID_PATH = /^(?:[^.[\]]+|\[\d+\])(?:\.?(?:[^.[\]]+|\[\d+\]))*$/;

export function structFieldPathError(path = ''): string | undefined {
  if (!path.trim()) {
    return 'Set a field path.';
  }
  if (!path.includes('$') && !VALID_PATH.test(path.trim())) {
    return 'Use keys separated by dots and [n] for array elements, for example items[0].value.';
  }
  return undefined;
}

/** The field of a struct channel a query reads, and that field's type. A missing path shows as an error once the
 *  path was edited, or when failed marks the query's last run as failed. */
export function StructField({
  query,
  onChange,
  failed,
  sample,
}: {
  query: NominalQuery;
  onChange: (query: NominalQuery) => void;
  failed: boolean;
  sample: ChannelSampleModel;
}) {
  const [touched, setTouched] = React.useState(false);
  const path = query.structFieldPath ?? '';
  const error = path.trim() || touched || failed ? structFieldPathError(path) : undefined;
  return (
    <InputRow
      label="Field"
      error={error}
      tooltip="Keys separated by dots and [n] for array elements, counted from 0, for example items[0].value, or a $variable. A path that does not exist, or a value not of the chosen type, returns no data rather than an error. Applied on Enter or when the field loses focus."
      controls={
        <>
          <RadioButtonGroup
            aria-label="Struct field type"
            options={TYPE_OPTIONS}
            value={query.structFieldType ?? 'numeric'}
            onChange={(structFieldType) => onChange(changeStructFieldQuery(query, { structFieldType }))}
          />
          <SampleButton sample={sample} show="Show sample" hide="Hide sample" />
        </>
      }
    >
      <CommitInput
        value={path}
        onCommit={(structFieldPath) => {
          setTouched(true);
          onChange(changeStructFieldQuery(query, { structFieldPath }));
        }}
        placeholder="meta.span.max"
        aria-label="Struct field path"
        width={30}
      />
    </InputRow>
  );
}
