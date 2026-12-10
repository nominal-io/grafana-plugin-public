import { useMemo } from 'react';
import type { NominalQuery } from '../../types';

export interface TemplateValueResolution {
  raw: string;
  resolved: string;
  hasTemplate: boolean;
  isResolved: boolean;
}

export interface QueryTemplateResolution {
  assetRid: TemplateValueResolution;
  datasetRid: TemplateValueResolution;
  runRid: TemplateValueResolution;
  dataScopeName: TemplateValueResolution;
  channel: TemplateValueResolution;
}

export type TemplateValueReplacer = (value: string) => string;

export function useResolutionSnapshot(value: TemplateValueResolution): TemplateValueResolution {
  const { raw, resolved, hasTemplate, isResolved } = value;

  return useMemo(
    () => ({
      raw,
      resolved,
      hasTemplate,
      isResolved,
    }),
    [raw, resolved, hasTemplate, isResolved]
  );
}

export function resolveTemplateValue(rawValue: string | undefined, replace: TemplateValueReplacer): TemplateValueResolution {
  const raw = rawValue || '';
  const hasTemplate = raw.includes('$');
  const resolved = raw ? replace(raw) : '';

  return {
    raw,
    resolved,
    hasTemplate,
    isResolved: !resolved.includes('$'),
  };
}

export function resolveQueryTemplateValues({
  query,
  replace,
}: {
  query: NominalQuery | undefined;
  replace: TemplateValueReplacer;
}): QueryTemplateResolution {
  return {
    assetRid: resolveTemplateValue(query?.assetRid, replace),
    datasetRid: resolveTemplateValue(query?.datasetRid, replace),
    runRid: resolveTemplateValue(query?.runRid, replace),
    dataScopeName: resolveTemplateValue(query?.dataScopeName, replace),
    channel: resolveTemplateValue(query?.channel, replace),
  };
}

export function templateDisplayLabel(value: TemplateValueResolution, displayName?: string): string {
  if (value.hasTemplate && value.isResolved && value.resolved && value.resolved !== value.raw) {
    return `${value.raw} \u2192 ${displayName || value.resolved}`;
  }
  return value.raw;
}
