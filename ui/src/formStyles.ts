// Match the host connection modal's FieldInput and use its live guest theme tokens.
export const formStyles = `
.mdb-connection { display:grid; gap:16px; color:var(--text-primary); font-family:var(--font-sans); font-size:14px; }
.mdb-connection *, .mdb-connection *::before, .mdb-connection *::after { box-sizing:border-box; }
.mdb-row { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:16px; align-items:start; }
.mdb-group { display:grid; gap:10px; min-width:0; margin:0; padding:0; border:0; }
.mdb-group legend { padding:0; margin-bottom:8px; color:var(--text-primary); font-size:12px; font-weight:600; }
.mdb-field { display:flex; flex-direction:column; gap:4px; min-width:0; }
.mdb-label { color:var(--text-muted); font-size:10px; font-weight:600; letter-spacing:.05em; text-transform:uppercase; line-height:15px; }
.mdb-connection input, .mdb-connection select { display:block; width:100%; min-width:0; height:38px; margin:0; padding:8px 12px; background:var(--bg-base); border:1px solid var(--border-strong); border-radius:var(--radius-md,6px); color:var(--text-primary); font:inherit; line-height:20px; transition:border-color .15s; }
.mdb-select { position:relative; min-width:0; }
.mdb-select select { -webkit-appearance:none; appearance:none; padding-inline-end:34px; cursor:pointer; text-overflow:ellipsis; }
.mdb-select::after { content:""; position:absolute; inset-inline-end:14px; top:50%; width:7px; height:7px; color:var(--text-muted); border:solid currentColor; border-width:0 1.5px 1.5px 0; transform:translateY(-65%) rotate(45deg); pointer-events:none; }
.mdb-mode-switch { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:4px; padding:4px; background:var(--bg-base); border:1px solid var(--border-strong); border-radius:var(--radius-md,6px); }
.mdb-mode { position:relative; padding:6px 10px; border-radius:4px; color:var(--text-muted); text-align:center; font-weight:500; cursor:pointer; }
.mdb-mode:has(input:checked) { background:var(--surface-secondary, var(--bg-elevated)); color:var(--text-primary); }
.mdb-mode:has(input:focus-visible) { outline:2px solid var(--border-focus); outline-offset:1px; }
.mdb-connection .mdb-mode input { position:absolute; width:1px; height:1px; padding:0; opacity:0; }
.mdb-connection input::placeholder { color:var(--text-muted); font-style:italic; }
.mdb-connection input:focus, .mdb-connection select:focus { border-color:var(--border-focus); outline:none; }
.mdb-connection input:focus-visible, .mdb-connection select:focus-visible, .mdb-secret-toggle:focus-visible { outline:2px solid var(--border-focus); outline-offset:2px; }
.mdb-secret { position:relative; }
.mdb-secret input { padding-right:42px; }
.mdb-secret-toggle { position:absolute; right:8px; top:50%; transform:translateY(-50%); display:flex; padding:4px; border:0; background:transparent; color:var(--text-muted); cursor:pointer; }
.mdb-secret-toggle:hover { color:var(--text-primary); }
.mdb-hint { margin:0; color:var(--text-muted); font-size:12px; line-height:18px; }
@media (max-width:560px) { .mdb-row { grid-template-columns:1fr; } }
`;
