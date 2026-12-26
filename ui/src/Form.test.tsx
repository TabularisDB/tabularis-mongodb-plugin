// @vitest-environment jsdom
import {afterEach, describe, expect, it, vi} from 'vitest';
import {cleanup, fireEvent, render, screen} from '@testing-library/react';
import {useState} from 'react';
import Form, {type Context} from './Form';

afterEach(cleanup);

function setup(initial: Record<string, string> = {}, overrides: Partial<Context> = {}) {
  const state = {extra: initial, secrets: {} as NonNullable<Context['secretFields']>};
  function Harness() {
    const [extra, setExtra] = useState(initial);
    const [secretFields, setSecrets] = useState<NonNullable<Context['secretFields']>>({});
    state.extra = extra;
    state.secrets = secretFields;
    return <Form context={{
      driver: 'mongodb-atlas', extra, secretFields,
      setExtraField: (key, value) => setExtra(previous => ({...previous, [key]: value})),
      setSecretField: (key, value) => setSecrets(previous => ({...previous, [key]: {value, dirty: true, hasStoredValue: false}})),
      ...overrides,
    }} />;
  }
  render(<Harness />);
  return state;
}
const pick = (name: string) => fireEvent.click(screen.getByRole('radio', {name}));
const isChecked = (name: string) => (screen.getByRole('radio', {name}) as HTMLInputElement).checked;

describe('connection form', () => {
  it('takes the authentication database for MongoDB only', () => {
    const state = setup();
    fireEvent.change(screen.getByLabelText('Authentication database'), {target: {value: 'admin'}});
    expect(state.extra).toEqual({auth_source: 'admin'});
    pick('Amazon DocumentDB');
    expect(screen.queryByLabelText('Authentication database')).toBeNull();
  });

  it('shows no DocumentDB settings to MongoDB users and stores nothing by itself', () => {
    const state = setup();
    expect(isChecked('MongoDB')).toBe(true);
    expect(screen.getAllByRole('radio')).toHaveLength(2);
    expect(state.extra).toEqual({});
  });

  it('offers a named AWS profile for IAM', () => {
    const state = setup();
    pick('Amazon DocumentDB');
    expect(isChecked('Username and password')).toBe(true);
    expect(screen.queryByLabelText('AWS profile name')).toBeNull();
    pick('AWS IAM');
    fireEvent.change(screen.getByLabelText('AWS profile name'), {target: {value: 'dev'}});
    expect(state.extra).toEqual({connection_profile: 'documentdb', auth: 'iam', profile: 'dev'});
  });

  it('keeps temporary credentials out of the saved fields', () => {
    const state = setup({connection_profile: 'documentdb', auth: 'iam', aws_identity: 'temporary'});
    fireEvent.change(screen.getByLabelText('AWS secret access key'), {target: {value: ' fixture '}});
    expect(state.secrets.secret_access_key.value).toBe(' fixture ');
    expect(JSON.stringify(state.extra)).not.toContain('fixture');
  });

  it('restores a saved connection and says that its secrets are stored', () => {
    setup({connection_profile: 'documentdb', auth: 'iam', aws_identity: 'temporary'}, {
      secretFields: {session_token: {value: '', hasStoredValue: true, dirty: false}},
    });
    expect(isChecked('Temporary AWS credentials')).toBe(true);
    expect((screen.getByLabelText('AWS session token') as HTMLInputElement).placeholder).toBe('Stored in keychain');
  });

  it('takes the database login, with the password kept out of the saved fields', () => {
    const state = setup({connection_profile: 'documentdb'});
    fireEvent.change(screen.getByLabelText('Database username'), {target: {value: 'reader'}});
    fireEvent.change(screen.getByLabelText('Database password'), {target: {value: ' p@ss '}});
    expect(state.extra).toEqual({connection_profile: 'documentdb', username: 'reader'});
    expect(state.secrets.password.value).toBe(' p@ss ');
    pick('AWS IAM');
    expect(screen.queryByLabelText('Database password')).toBeNull();
  });

  it('hides the host password only for Amazon DocumentDB', () => {
    const setCredentialFieldsHidden = vi.fn();
    setup({}, {setCredentialFieldsHidden});
    expect(setCredentialFieldsHidden).not.toHaveBeenCalled();
    pick('Amazon DocumentDB');
    expect(setCredentialFieldsHidden).toHaveBeenCalledWith(true);
  });

  it('never takes secrets on a host without keychain fields', () => {
    const setExtraField = vi.fn();
    setup({connection_profile: 'documentdb', auth: 'iam', aws_identity: 'temporary'}, {setSecretField: undefined, setExtraField});
    expect(screen.getByRole('alert').textContent).toContain('0.36.0');
    expect(screen.queryByLabelText('AWS secret access key')).toBeNull();
  });
});
