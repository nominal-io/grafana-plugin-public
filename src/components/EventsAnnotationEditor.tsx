import React, { useCallback, useEffect, useRef, useState } from 'react';
import { QueryEditorProps } from '@grafana/data';
import { Combobox, ComboboxOption, InlineField, MultiCombobox, Stack, Text } from '@grafana/ui';
import type { DataSource } from '../datasource';
import { NominalDataSourceOptions, NominalQuery, QUERY_TYPE_EVENTS } from '../types';
import { fetchAnyAssetByRid, searchAllAssets, searchEventLabels } from '../utils/api';
import { dashboardVariableOptions } from './queryBuilder/variableOptions';
import { notifyError } from './queryBuilder/notifyError';
import { useSearchPause } from './queryBuilder/searchPause';

type Props = QueryEditorProps<DataSource, NominalQuery, NominalDataSourceOptions>;

const eventTypeOptions = ['INFO', 'FLAG', 'ERROR', 'SUCCESS'].map((value) => ({ value }));

export function EventsAnnotationEditor({ query, onChange, datasource }: Props) {
  // Changes only save: Grafana reruns annotations when the saved query changes, and
  // onRunQuery still holds the previous query at that point.
  const update = (patch: Partial<NominalQuery>) => onChange({ ...query, queryType: QUERY_TYPE_EVENTS, ...patch });

  const [savedTitle, setSavedTitle] = useState<{ rid: string; title: string }>();
  useEffect(() => {
    const rid = query.assetRid;
    if (!rid) {
      return;
    }
    let cancelled = false;
    fetchAnyAssetByRid(datasource, rid)
      .then((asset) => !cancelled && asset && setSavedTitle({ rid, title: asset.title }))
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, [datasource, query.assetRid]);
  const assetValue =
    savedTitle && savedTitle.rid === query.assetRid
      ? { value: savedTitle.rid, label: savedTitle.title }
      : query.assetRid;

  // Counts searches so only the latest failed one reports its error.
  const searches = useRef({ assets: 0, labels: 0 });

  const loadAssets = useCallback(
    async (text: string): Promise<Array<ComboboxOption<string>>> => {
      const variables = dashboardVariableOptions(text);
      const search = ++searches.current.assets;
      try {
        const assets = await searchAllAssets(datasource, text);
        return [...variables, ...assets.map((a) => ({ value: a.rid, label: a.title }))];
      } catch {
        if (search === searches.current.assets) {
          notifyError('Unable to load Nominal assets', 'Check the data source configuration and try again.');
        }
        return variables;
      }
    },
    [datasource]
  );

  const loadLabels = useCallback(
    async (text: string): Promise<Array<ComboboxOption<string>>> => {
      const variables = dashboardVariableOptions(text);
      const search = ++searches.current.labels;
      try {
        const labels = await searchEventLabels(datasource, text);
        return [...variables, ...labels.map((value) => ({ value }))];
      } catch {
        if (search === searches.current.labels) {
          notifyError('Unable to load Nominal event labels', 'Check the data source configuration and try again.');
        }
        return variables;
      }
    },
    [datasource]
  );
  const assetSearch = useSearchPause(loadAssets);
  const labelSearch = useSearchPause(loadLabels);

  return (
    <Stack direction="column" gap={1}>
      <Text variant="bodySmall" color="secondary">
        An asset is required. Leave event types and labels empty to include all events. Shows events that overlap the
        dashboard time range, up to 1,000, newest first.
      </Text>
      <div {...assetSearch.wrapper}>
        <InlineField label="Asset" labelWidth={14}>
          <Combobox
            id="nominal-annotation-asset"
            value={assetValue || null}
            options={assetSearch.options}
            onChange={(o) => {
              if (o?.label) {
                setSavedTitle({ rid: o.value, title: o.label });
              }
              update({ assetRid: o?.value });
            }}
            placeholder="Search assets or choose a variable"
            createCustomValue
            isClearable
            width={40}
          />
        </InlineField>
      </div>
      <InlineField label="Event types" labelWidth={14}>
        <MultiCombobox
          options={eventTypeOptions}
          value={query.eventTypes ?? []}
          onChange={(selected) => update({ eventTypes: selected.map((o) => o.value) })}
          placeholder="All types"
          width={40}
        />
      </InlineField>
      <div {...labelSearch.wrapper}>
        <InlineField label="Labels" labelWidth={14}>
          <MultiCombobox
            options={labelSearch.options}
            value={query.eventLabels ?? []}
            onChange={(selected) => update({ eventLabels: selected.map((o) => o.value) })}
            placeholder="All labels"
            createCustomValue
            width={40}
          />
        </InlineField>
      </div>
    </Stack>
  );
}
