import React from 'react';
import { css } from '@emotion/css';
import type { GrafanaTheme2 } from '@grafana/data';
import { FieldValidationMessage, InlineField, Stack, useStyles2 } from '@grafana/ui';

const LABEL_WIDTH = 8;

const getStyles = (theme: GrafanaTheme2) => ({
  // Lines the message up with the input: the label's width plus its right margin.
  error: css({ marginLeft: theme.spacing(LABEL_WIDTH + 0.5) }),
});

/** A labelled input followed by its controls. The error shows under the input, outside the row, so it neither
 *  widens the field nor moves the controls. The row wraps on a narrow editor. */
export function InputRow({
  label,
  tooltip,
  error,
  children,
  controls,
}: {
  label: string;
  tooltip: string;
  error?: string;
  children: React.ReactElement<Record<string, unknown>>;
  controls?: React.ReactNode;
}) {
  const styles = useStyles2(getStyles);
  return (
    <div>
      <Stack gap={1} direction="row" wrap alignItems="flex-start">
        <InlineField label={label} labelWidth={LABEL_WIDTH} invalid={Boolean(error)} tooltip={tooltip}>
          {children}
        </InlineField>
        {controls}
      </Stack>
      {error && (
        <div className={styles.error}>
          <FieldValidationMessage>{error}</FieldValidationMessage>
        </div>
      )}
    </div>
  );
}
