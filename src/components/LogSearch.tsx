import React from 'react';
import { InlineField, RadioButtonGroup, Stack } from '@grafana/ui';
import type { LogSearchMode, NominalQuery } from '../types';
import { CommitInput } from './CommitInput';
import { changeLogSearchQuery } from './queryBuilder/queryMutations';

const MODE_OPTIONS: Array<{ label: string; value: LogSearchMode }> = [
  { label: 'Contains', value: 'contains' },
  { label: 'Regex', value: 'regex' },
];

export function LogSearch({ query, onChange }: { query: NominalQuery; onChange: (query: NominalQuery) => void }) {
  return (
    <Stack gap={1} direction="row" alignItems="center">
      <InlineField
        label="Search"
        tooltip="Keep log lines whose message matches. Applied on Enter or when the field loses focus."
      >
        <CommitInput
          value={query.logSearch ?? ''}
          onCommit={(logSearch) => onChange(changeLogSearchQuery(query, { logSearch }))}
          placeholder="Message text"
          aria-label="Log message search"
          width={30}
        />
      </InlineField>
      <RadioButtonGroup
        size="sm"
        options={MODE_OPTIONS}
        value={query.logSearchMode ?? 'contains'}
        onChange={(logSearchMode) => onChange(changeLogSearchQuery(query, { logSearchMode }))}
      />
    </Stack>
  );
}
