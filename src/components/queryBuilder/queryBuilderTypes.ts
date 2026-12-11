import type { SelectableValue } from '@grafana/data';
import type { ComboboxOption } from '@grafana/ui';

export type PickerOption = ComboboxOption<string>;
export type AssetOption = PickerOption;
export type DataScopeOption = PickerOption;
export type ChannelOption = PickerOption & { dataType?: string };
export type ChannelOptionsLoader = (searchText: string) => Promise<ChannelOption[]>;
export type PickerOptionsLoader = (searchText: string) => Promise<PickerOption[]>;

export type AggregationDisplayKind = 'string' | 'log' | 'numeric' | 'array';
export type AggregationOption = SelectableValue<string> & { value: string; group?: string };

export interface AggregationState {
  kind: AggregationDisplayKind;
  tooltip: string;
  value: string[];
  options: AggregationOption[];
}

export interface ChannelSource {
  complete: boolean;
  dataSourceRids: string[];
  canSearchChannels: boolean;
  channelPickerKey: string;
}

export type SourceMode = 'asset' | 'dataset';
