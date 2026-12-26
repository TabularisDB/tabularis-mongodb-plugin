import {useEffect, useId, useState, type ReactNode} from 'react';
import {formStyles} from './formStyles';

type Option = [value: string, label: string];

export interface Context {
  driver: string;
  extra: Record<string, string>;
  setExtraField: (key: string, value: string) => void;
  credentialFieldsHidden?: boolean;
  setCredentialFieldsHidden?: (hidden: boolean) => void;
  secretFields?: Record<string, {value: string; hasStoredValue: boolean; dirty: boolean}>;
  setSecretField?: (key: string, value: string) => void;
}

const profiles: Option[] = [['mongodb', 'MongoDB'], ['documentdb', 'Amazon DocumentDB']];
const authentications: Option[] = [['password', 'Username and password'], ['iam', 'AWS IAM']];
const identities: Option[] = [['profile', 'Named AWS profile'], ['temporary', 'Temporary AWS credentials']];
const secrets: Option[] = [
  ['access_key_id', 'AWS access key ID'],
  ['secret_access_key', 'AWS secret access key'],
  ['session_token', 'AWS session token'],
];

export default function Form({context: c}: {context: Context}) {
  const id = useId();
  const [visible, setVisible] = useState<Record<string, boolean>>({});
  const isDocumentDB = c.extra.connection_profile === 'documentdb';
  const usesIAM = isDocumentDB && c.extra.auth === 'iam';
  const identity = c.extra.aws_identity || 'profile';

  // The host's own password field is not used here. Depend on the values only:
  // the callbacks change identity on every host update.
  useEffect(() => {
    if (!!c.credentialFieldsHidden !== isDocumentDB) c.setCredentialFieldsHidden?.(isDocumentDB);
  }, [c.credentialFieldsHidden, isDocumentDB]);

  function choice(key: string, legend: string, selected: string, options: Option[]) {
    return <fieldset className="mdb-group">
      <legend>{legend}</legend>
      <div className="mdb-mode-switch">
        {options.map(([value, label]) => <label className="mdb-mode" key={value}>
          <input type="radio" name={`${id}-${key}`} value={value} checked={selected === value}
            onChange={() => c.setExtraField(key, value)} />
          {label}
        </label>)}
      </div>
    </fieldset>;
  }

  function textField(key: string, label: string, placeholder = '') {
    return <div className="mdb-field">
      <label className="mdb-label" htmlFor={`${id}-${key}`}>{label}</label>
      <input id={`${id}-${key}`} value={c.extra[key] ?? ''} placeholder={placeholder}
        autoComplete="off" autoCorrect="off" autoCapitalize="off" spellCheck={false}
        onChange={event => c.setExtraField(key, event.target.value)} />
    </div>;
  }

  function secretField([key, label]: Option) {
    const stored = c.secretFields?.[key];
    return <div className="mdb-field" key={key}>
      <label className="mdb-label" htmlFor={`${id}-${key}`}>{label}</label>
      <div className="mdb-secret">
        <input id={`${id}-${key}`} type={visible[key] ? 'text' : 'password'} value={stored?.value ?? ''}
          placeholder={stored?.hasStoredValue && !stored.dirty ? 'Stored in keychain' : ''}
          autoComplete="off" autoCorrect="off" autoCapitalize="off" spellCheck={false}
          onChange={event => c.setSecretField?.(key, event.target.value)} />
        <button className="mdb-secret-toggle" type="button" aria-pressed={!!visible[key]}
          aria-label={`${visible[key] ? 'Hide' : 'Show'} ${label}`}
          onClick={() => setVisible(previous => ({...previous, [key]: !previous[key]}))}>
          <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true">
            <path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z" />
            <circle cx="12" cy="12" r="3" />
            {visible[key] && <path d="m3 3 18 18" />}
          </svg>
        </button>
      </div>
    </div>;
  }

  const hint = (children: ReactNode) => <p className="mdb-hint">{children}</p>;

  return <section aria-label="MongoDB connection" className="mdb-connection">
    <style>{formStyles}</style>
    {choice('connection_profile', 'Connection profile', isDocumentDB ? 'documentdb' : 'mongodb', profiles)}
    {!isDocumentDB && <>
      {textField('auth_source', 'Authentication database', 'Optional')}
      {hint(<>The database where the user was created, often <code>admin</code>. Set it if the login fails.
        An <code>authSource</code> in the connection string wins.</>)}
    </>}
    {isDocumentDB && <>
      {hint(<>Paste the cluster endpoint in the connection string, for example <code>mongodb://my-cluster.cluster-….docdb.amazonaws.com:27017/</code>.
        TLS, Amazon's certificates and <code>retryWrites=false</code> are set for you. Options you write in the connection string win.</>)}
      {choice('auth', 'Authentication', usesIAM ? 'iam' : 'password', authentications)}
      {!usesIAM && (c.setSecretField
        ? <>
          <div className="mdb-row">
            {textField('username', 'Database username')}
            {secretField(['password', 'Database password'])}
          </div>
          {hint('Leave them empty if the connection string already contains them. Tabularis stores the password in the system keychain when you save.')}
        </>
        : hint('Write the username and password in the connection string.'))}
      {usesIAM && <>
        {hint('For instance-based clusters with engine 5.0. Leave the username and password out of the connection string.')}
        {choice('aws_identity', 'AWS identity', identity, identities)}
        {identity === 'profile' && <>
          {textField('profile', 'AWS profile name', 'Your named profile')}
          {hint(<>Works with IAM Identity Center (SSO) and AssumeRole profiles. For SSO, run <code>aws sso login --profile &lt;name&gt;</code> first.</>)}
        </>}
        {identity === 'temporary' && (c.setSecretField
          ? <>
            {secrets.map(secretField)}
            {hint('Tabularis stores these in the system keychain when you save. Replace them when they expire.')}
          </>
          : <p role="alert" className="mdb-hint">Temporary credentials need Tabularis 0.36.0 or later, which stores them in the system keychain.</p>)}
      </>}
    </>}
  </section>;
}
