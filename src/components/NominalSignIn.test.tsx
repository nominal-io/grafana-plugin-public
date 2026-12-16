import React from 'react';
import { act, fireEvent, render, screen } from '@testing-library/react';
import type { DataSource } from '../datasource';
import { NominalSignIn } from './NominalSignIn';

const signedIn = { signedIn: true, signIns: 1 };
const renderSignedIn = (signOutError: unknown) => {
  const datasource = {
    usesOAuth: true,
    subscribeOAuthState: () => () => {},
    getOAuthState: () => signedIn,
    signOutOAuth: jest.fn().mockRejectedValue(signOutError),
  } as unknown as DataSource;
  render(<NominalSignIn datasource={datasource} onSignedIn={jest.fn()} />);
  return datasource;
};
const message = 'Could not sign out of Nominal. Try again.';

it('says so when signing out fails', async () => {
  renderSignedIn({ status: 500 });

  fireEvent.click(screen.getByRole('button', { name: 'Sign out of Nominal' }));

  expect(await screen.findByText(message)).toBeInTheDocument();
});

it('shows no error when signing out fails with a 401', async () => {
  const datasource = renderSignedIn({ status: 401 });

  // eslint-disable-next-line @typescript-eslint/no-deprecated
  await act(async () => {
    fireEvent.click(screen.getByRole('button', { name: 'Sign out of Nominal' }));
  });

  expect(datasource.signOutOAuth).toHaveBeenCalled();
  expect(screen.queryByText(message)).not.toBeInTheDocument();
});
