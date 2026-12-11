import React, { ChangeEvent } from 'react';
import { css } from '@emotion/css';
import { InlineField, Input, RadioButtonGroup, SecretInput, useStyles2 } from '@grafana/ui';
import { DataSourcePluginOptionsEditorProps, GrafanaTheme2 } from '@grafana/data';
import { NominalDataSourceOptions, NominalSecureJsonData } from '../types';

interface Props extends DataSourcePluginOptionsEditorProps<NominalDataSourceOptions, NominalSecureJsonData> { }

const getStyles = (theme: GrafanaTheme2) => ({
  quickSetup: css({
    backgroundColor: theme.colors.background.secondary,
    borderRadius: theme.shape.radius.default,
    marginTop: theme.spacing(2),
    padding: theme.spacing(1.5),
  }),
  quickSetupTitle: css({
    color: theme.colors.text.primary,
    fontSize: theme.typography.h5.fontSize,
    margin: `0 0 ${theme.spacing(1)} 0`,
  }),
  quickSetupNote: css({
    color: theme.colors.text.primary,
    fontSize: theme.typography.bodySmall.fontSize,
    lineHeight: theme.typography.body.lineHeight,
    margin: `0 0 ${theme.spacing(1)} 0`,
  }),
  quickSetupList: css({
    color: theme.colors.text.primary,
    fontSize: theme.typography.bodySmall.fontSize,
    lineHeight: theme.typography.body.lineHeight,
    margin: 0,
    paddingLeft: theme.spacing(2.5),
  }),
});

export function ConfigEditor(props: Props) {
  const { onOptionsChange, options } = props;
  const styles = useStyles2(getStyles);
  const { jsonData, secureJsonData, secureJsonFields } = options;
  const apiKey = secureJsonData?.apiKey || '';

  const onBaseUrlChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      jsonData: {
        ...jsonData,
        baseUrl: event.target.value,
      },
    });
  };

  const onJsonDataChange = (patch: Partial<NominalDataSourceOptions>) => {
    onOptionsChange({ ...options, jsonData: { ...jsonData, ...patch } });
  };
  const usesOAuth = jsonData.authMode === 'oauth';

  const onWorkspaceRidChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      jsonData: {
        ...jsonData,
        workspaceRid: event.target.value,
      },
    });
  };

  // Secure field (only sent to the backend)
  const onAPIKeyChange = (event: ChangeEvent<HTMLInputElement>) => {
    onOptionsChange({
      ...options,
      secureJsonData: {
        apiKey: event.target.value,
      },
    });
  };

  const onResetAPIKey = () => {
    onOptionsChange({
      ...options,
      secureJsonFields: {
        ...options.secureJsonFields,
        apiKey: false,
      },
      secureJsonData: {
        ...options.secureJsonData,
        apiKey: '',
      },
    });
  };

  return (
    <>
      <InlineField
        label="Base URL"
        labelWidth={26}
        interactive
        tooltip={'Nominal API base URL including the full path (e.g., https://api.gov.nominal.io/api)'}
      >
        <Input
          id="config-editor-base-url"
          onChange={onBaseUrlChange}
          value={jsonData.baseUrl || ''}
          placeholder="https://api.gov.nominal.io/api"
          width={40}
        />
      </InlineField>


      <InlineField label="Authentication" labelWidth={26} tooltip="OAuth queries Nominal as each signed-in Grafana user">
        <RadioButtonGroup<'apiKey' | 'oauth'>
          value={usesOAuth ? 'oauth' : 'apiKey'}
          options={[{ label: 'API key', value: 'apiKey' }, { label: 'Nominal sign-in (OAuth)', value: 'oauth' }]}
          onChange={(authMode) => onJsonDataChange({ authMode })}
        />
      </InlineField>

      {usesOAuth && (
        <InlineField label="OAuth Client ID" labelWidth={26} tooltip="The client ID Nominal registered for this Grafana">
          <Input
            id="config-editor-oauth-client-id"
            onChange={(event: ChangeEvent<HTMLInputElement>) => onJsonDataChange({ oauthClientId: event.target.value })}
            value={jsonData.oauthClientId || ''}
            width={40}
          />
        </InlineField>
      )}

      {usesOAuth && (
        <InlineField label="OAuth Client Secret" labelWidth={26} tooltip="Required if Nominal registered this client with a secret">
          <SecretInput
            id="config-editor-oauth-client-secret"
            isConfigured={secureJsonFields?.oauthClientSecret || false}
            value={secureJsonData?.oauthClientSecret || ''}
            width={40}
            onReset={() =>
              onOptionsChange({
                ...options,
                secureJsonFields: { ...options.secureJsonFields, oauthClientSecret: false },
                secureJsonData: { ...options.secureJsonData, oauthClientSecret: '' },
              })
            }
            onChange={(event: ChangeEvent<HTMLInputElement>) =>
              onOptionsChange({ ...options, secureJsonData: { ...options.secureJsonData, oauthClientSecret: event.target.value } })
            }
          />
        </InlineField>
      )}

      {!usesOAuth && (
        <InlineField
          label="API Key"
          labelWidth={26}
          interactive
          tooltip={'Your Nominal API key (NOM_KEY) - this is stored securely and only sent to the backend'}
        >
          <SecretInput
            required
            id="config-editor-api-key"
            isConfigured={secureJsonFields?.apiKey || false}
            value={apiKey}
            placeholder="Enter your Nominal API key"
            width={40}
            onReset={onResetAPIKey}
            onChange={onAPIKeyChange}
          />
        </InlineField>
      )}


      <InlineField
        label="Workspace RID"
        labelWidth={26}
        interactive
        tooltip={
          'Recommended. Selects the SQL workspace and limits Compute asset and dataset search, including datasets() variables. SQL otherwise uses the API key’s default workspace. A pasted asset or dataset RID still resolves from any workspace the key can access.'
        }
      >
        <Input
          id="config-editor-workspace-rid"
          onChange={onWorkspaceRidChange}
          value={jsonData.workspaceRid || ''}
          placeholder="ri.security.<env>.workspace.<uuid>"
          width={40}
        />
      </InlineField>

      <div className={styles.quickSetup}>
        <h4 className={styles.quickSetupTitle}>Quick Setup Guide:</h4>
        <p className={styles.quickSetupNote}>
          In Nominal, open <strong>Settings &gt; API keys</strong> to copy the Base URL
          {usesOAuth ? ' and Workspace RID.' : ', API key and Workspace RID.'}
        </p>
        <ol className={styles.quickSetupList}>
          <li>Paste the Base URL, including the /api path (e.g. https://api.gov.nominal.io/api)</li>
          {usesOAuth ? (
            <li>Enter the OAuth Client ID that Nominal registered for this Grafana, and its secret if it has one</li>
          ) : (
            <li>Create a Nominal API key and paste it in the API Key field</li>
          )}
          <li>Recommended: paste a Workspace RID to choose the SQL workspace and limit asset and dataset search</li>
          <li>Click &quot;Save &amp; Test&quot; to verify and save the configuration</li>
          <li>In a panel, choose Compute or SQL for each query using this data source</li>
        </ol>
      </div>
    </>
  );
}
