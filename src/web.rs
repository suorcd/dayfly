//! Simple human web frontend, served by the same binary in HTTP mode.
//!
//! Server-rendered HTML with a small vanilla-JS drag-and-drop and
//! clipboard-paste enhancement; no JavaScript framework and no frontend
//! build step. Two pages, plus a view page that falls out naturally:
//!
//! * `GET /` — combined new-paste form: drop, choose, or paste a file,
//!   or paste text, with a TTL selector.
//! * `GET /pastes` — current pastes for a date, from the bucket scan
//!   (no database), with a delete action per row.
//! * `GET /view/<id>` — one paste: text in `<pre>`, image inline,
//!   everything else as a download link. The `line_numbers` and `syntax`
//!   query parameters override the display options for one request.
//!
//! Theme: adapted base look from the user's own site stylesheet,
//! https://suorcd.us/style.css (verified live as the site's single
//! stylesheet), palette `cyberpunkNeon` — the live look. Only the
//! relevant base rules are adapted here; the whole stylesheet is NOT
//! copied, and the file's other two palettes (`green-dark`,
//! `neon-dark01`) are deliberately NOT used. Blog-specific rules
//! (post lists, hero scanline animation, code tabs, tag pills) are
//! omitted unless they directly serve a pastebin page.
//!
//! Fonts: the site's stack is JetBrainsMono Nerd Font / JetBrains
//! Mono / Hack / Fira Code for body and Source Code Pro / Hack for
//! code. Those fonts are NOT bundled here (licensing for this use
//! was not established); the stack falls back to system monospace on
//! machines without them. Flagged in README.
//!
//! Auth: these pages are under the same model as the API. When
//! `DAYFLY_HTTP_BEARER_TOKEN` is set, the API check applies to
//! these routes too, which plain browser forms cannot satisfy (a
//! form cannot send an `Authorization` header). For browser use,
//! run on a private network / localhost without the token set, and
//! use the token for API clients. See README. No public sharing,
//! accounts, or comments are added.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Duration;

use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Extension, Multipart, Path, Query, Request, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, HOST, ORIGIN, REFERER};
use axum::http::uri::{Authority, Uri};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{map_response, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Form, Router};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::Deserialize;

use crate::client_addr::ClientAddr;
use crate::config::{parse_bool_flag, Config, LISTING_DISABLED_MESSAGE};
use crate::http::{
    check_auth, check_list_access, check_paste_control, check_read_auth, parse_list_cursor,
    peer_is_trusted, public_base, read_metadata_field, split_tags, status_for, AppState,
    BufferedBytesGuard, ListAccessError, MultipartFieldError, MULTIPART_METADATA_MAX_BYTES,
};
use crate::store::{
    default_list_window, parse_list_window_request, ListCursor, ListPage, ListWindowRequest,
    PasteFields, PasteSummary, Store, StoreError, StoredPaste, Ttl,
};
use crate::syntax;

/// Adapted base look from suorcd.us/style.css, palette cyberpunkNeon
/// (background #091833, text #e3e8fc, accent #ea00d9, code background
/// #133e7c, border #0abdc6). Dark-only, no light-mode switch in v1.
const CSS: &str = r#"
body{font-family:"JetBrainsMono Nerd Font","JetBrains Mono",Hack,"Fira Code",ui-monospace,Menlo,Consolas,monospace;line-height:1.6;color:#e3e8fc;background:#091833;max-width:1200px;margin:0 auto;padding:20px}
header{padding-bottom:1rem;background:linear-gradient(to bottom,transparent 96%,transparent 100%)}
header::after{content:"";display:block;height:2px;margin-top:1rem;background:linear-gradient(to right,#ea00d9,transparent)}
nav{display:flex;gap:1rem;flex-wrap:wrap;align-items:center}
nav .prompt{color:#0abdc6;opacity:.6}
nav a{padding:.25rem .5rem;border:1px dashed transparent;border-radius:4px}
nav a:hover{border-color:#0abdc6;box-shadow:0 0 10px rgba(10,189,198,.35)}
nav a.active{color:#0abdc6;text-decoration:underline;text-underline-offset:.3rem;border-color:#0abdc6;box-shadow:0 0 10px rgba(10,189,198,.35)}
h1{font-size:1.8rem;text-transform:lowercase;color:#ea00d9;text-shadow:0 0 12px rgba(234,0,217,.55)}
h2{font-size:1.3rem;text-transform:lowercase;color:#ea00d9;border-bottom:1px dotted #0abdc6;padding-bottom:.25rem}
hr{border:none;border-top:1px dashed #0abdc6;margin:1.5rem 0;opacity:.6}
a{color:#ea00d9;text-decoration:none}
a:hover{text-decoration:underline;text-shadow:0 0 8px rgba(234,0,217,.8)}
table{border-collapse:collapse;width:100%;table-layout:fixed} th,td{text-align:left;padding:.35rem .4rem;border:1px dashed #0abdc6;vertical-align:top}
.col-link{width:26ch}
.col-title{width:13ch}
.col-filename{width:22ch}
.col-content-type{width:8.5rem}
.col-size{width:8ch}
.col-created{width:22ch}
.col-ttl{width:4ch}
.col-action{width:9ch}
.content-type-cell{display:block;max-width:calc(7.5rem - 1ch);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.size-cell{text-align:right;white-space:nowrap}
.size-unit{display:inline-block;min-width:3ch;text-align:left;margin-left:.4ch}
th:nth-child(4){text-align:center}
.ttl-header{cursor:help;text-decoration:underline dotted;text-underline-offset:.25rem}
.hint{color:#0abdc6;cursor:help;text-decoration:underline dotted;text-underline-offset:.25rem;font-size:.95rem}
.view-bar{display:grid;grid-template-columns:1fr auto;align-items:center;gap:.5rem;margin-bottom:1rem}
.view-actions{display:flex;flex-wrap:wrap;gap:.5rem}
.metadata-toggle{position:absolute;opacity:0;width:1px;height:1px}
.metadata-label{grid-column:2;text-align:right;cursor:pointer;color:#0abdc6}
.metadata-label::before{content:"▶ "}
.metadata-toggle:checked ~ .metadata-label::before{content:"▼ "}
.metadata-toggle:focus-visible ~ .metadata-label{outline:1px dashed #0abdc6;outline-offset:.2rem}
.metadata-panel{grid-column:1/-1;display:none;margin-top:.5rem;padding:1rem;border:1px dashed #0abdc6;border-radius:8px;background:rgba(19,62,124,.35)}
.metadata-panel form{background:none;border:0;padding:0;margin:0;border-radius:0;backdrop-filter:none}
.metadata-panel form + form{margin-top:.75rem}
.not-found{text-align:center;margin:2rem 0}
.not-found-code{font-size:5rem;line-height:1.1;margin-bottom:.5rem;color:#0abdc6;text-shadow:0 0 15px rgba(10,189,198,.55)}
.not-found h2{border-bottom:none;margin-top:0}
.not-found-log{max-width:650px;margin:1.5rem auto 2rem;text-align:left;font-size:.95rem}
.nf-user{color:#ea00d9}
.nf-error{color:#ffb86c}
.nf-muted{opacity:.7}
.nf-warn{color:#e5c07b}
.nf-cursor{animation:nf-blink 1s step-end infinite}
@keyframes nf-blink{0%,100%{opacity:1}50%{opacity:0}}
.metadata-toggle:checked ~ .metadata-panel{display:block}
.content-box{position:relative}
.content-box pre{margin:0;padding-right:6rem}
.copy-content{position:absolute;top:.5rem;right:.5rem}
pre.numbered{counter-reset:line;white-space:pre;overflow-x:auto}
pre.syntax{white-space:pre;overflow-x:auto}
.content-box pre.wrap{white-space:pre-wrap;word-wrap:break-word}
.content-box pre.nowrap{white-space:pre;word-wrap:normal;overflow-x:auto}
pre.numbered .line{counter-increment:line}
pre.numbered .ln{user-select:none}
pre.numbered .ln::before{content:counter(line);display:inline-block;min-width:3ch;margin-right:1ch;text-align:right;opacity:.5}
a.button{display:inline-block;font-size:1rem;padding:.35rem .8rem;cursor:pointer;background:rgba(19,62,124,.5);color:#e3e8fc;border:1px dashed #0abdc6;border-radius:4px;text-decoration:none}
a.button:hover{text-decoration:none;box-shadow:0 0 10px rgba(10,189,198,.4)}
.table-wrap{overflow-x:auto}
.list-panel{width:max-content;max-width:100%}
.list-panel form{margin-bottom:1rem}
.filename-cell{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
th:first-child,td:first-child{white-space:nowrap}
td:first-child{overflow:hidden;text-overflow:ellipsis}
th:nth-child(4),td:nth-child(4){white-space:nowrap}
th:nth-child(5),td:nth-child(5){white-space:nowrap}
th:nth-child(6),td:nth-child(6){text-align:center;white-space:nowrap}
th:nth-child(7),td:nth-child(7){text-align:center}
th{color:#ea00d9}
.card,form{background:rgba(19,62,124,.35);border:1px dashed #0abdc6;border-radius:8px;padding:1rem;backdrop-filter:blur(4px)}
details{background:rgba(19,62,124,.35);border:1px dashed #0abdc6;border-radius:8px;padding:.5rem 1rem;margin-bottom:1rem}
summary{cursor:pointer;color:#0abdc6}
td form{display:inline;background:none;border:0;padding:0;border-radius:0;backdrop-filter:none}
details form{background:none;border:0;padding:0;border-radius:0;backdrop-filter:none;margin:0}
.dropzone{display:block;border:2px dashed #0abdc6;border-radius:8px;padding:1.5rem;margin-bottom:.5rem;text-align:center;cursor:pointer;background:rgba(19,62,124,.2)}
.dropzone:hover,.dropzone.dragover,.dropzone:focus-within{border-color:#ea00d9;box-shadow:0 0 12px rgba(234,0,217,.35)}
.dropzone input[type=file]{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}
.dropzone-title{display:block;font-weight:bold;color:#ea00d9}
.dropzone .muted{display:block}
.dropzone .error{color:#ff6b6b;border-color:#ff6b6b}
.dropzone.compact{display:inline-flex;flex-direction:column;align-items:flex-start;gap:.35rem;width:auto;max-width:100%;margin:0;padding:.45rem .8rem;border-width:1px;text-align:left;font-size:.95rem}
.dropzone.compact .badge{align-self:center;text-align:center}
.dropzone.compact .dropzone-limit{align-self:center;text-align:center}
.dropzone-line{display:inline-flex;flex-wrap:wrap;align-items:baseline;gap:.4rem}
.badge{display:inline-block;max-width:100%;font-size:.8rem;line-height:1.4;padding:.05rem .5rem;border:1px solid #0abdc6;border-radius:999px;color:#0abdc6;background:rgba(10,189,198,.12);overflow-wrap:anywhere}
.form-actions{display:flex;flex-wrap:wrap;gap:.75rem;align-items:stretch;margin-top:1rem}
details.cli-hint{margin-top:1.5rem}
form > p:first-child{margin-top:0}
form > p:last-child{margin-bottom:0}
.form-row{display:flex;flex-wrap:wrap;align-items:center;gap:.5rem 1.25rem}
.form-row p{margin:0}
.form-row input{min-width:16rem;max-width:100%}
.optional-bar{display:grid;grid-template-columns:1fr auto;align-items:center;gap:.5rem;margin-bottom:1rem}
.optional-bar p{margin:0}
.optional-toggle{position:absolute;opacity:0;width:1px;height:1px}
.optional-label{grid-column:2;text-align:right;cursor:pointer;color:#0abdc6}
.optional-label::before{content:"▶ "}
.optional-toggle:checked ~ .optional-label::before{content:"▼ "}
.optional-toggle:focus-visible ~ .optional-label{outline:1px dashed #0abdc6;outline-offset:.2rem}
.optional-panel{grid-column:1/-1;display:none;margin-top:.5rem;padding:1rem;border:1px dashed #0abdc6;border-radius:8px;background:rgba(19,62,124,.35)}
.optional-toggle:checked ~ .optional-panel{display:block}
.form-actions .dropzone.compact{justify-content:center}
.form-actions button[type=button]{align-self:center}
.form-actions button[type=submit]{margin-left:auto}
.upload-loading{display:flex;align-items:center;gap:.5rem;margin-top:1rem}
.upload-loading[hidden]{display:none}
.spinner{width:1rem;height:1rem;border:2px solid #0abdc6;border-top-color:#ea00d9;border-radius:50%;animation:spin .8s linear infinite}
@keyframes spin{to{transform:rotate(360deg)}}
@media (prefers-reduced-motion:reduce){.spinner{animation:none}}
textarea{width:100%;min-height:12rem;box-sizing:border-box;font-family:"Source Code Pro",Hack,ui-monospace,Menlo,Consolas,monospace;background:#133e7c;color:#e3e8fc;border:1px dashed #0abdc6;border-radius:4px;padding:.5rem}
input,select{font-size:1rem;padding:.3rem .5rem;background:#133e7c;color:#e3e8fc;border:1px dashed #0abdc6;border-radius:4px}
textarea:disabled,input:disabled{opacity:.45;background:#0d2447;color:#9aa6c4;border-color:#4a5568;cursor:not-allowed}
button{font-size:1rem;padding:.35rem .8rem;cursor:pointer;background:rgba(19,62,124,.5);color:#e3e8fc;border:1px dashed #0abdc6;border-radius:4px}
button:hover{box-shadow:0 0 10px rgba(10,189,198,.4)}
pre,code{font-family:"Source Code Pro",Hack,ui-monospace,Menlo,Consolas,monospace;background:#133e7c;border:1px dashed #0abdc6;border-radius:4px}
pre{white-space:pre-wrap;word-wrap:break-word;padding:1rem;overflow-x:auto}
.diff-line{display:block;padding:0 .4rem;white-space:pre-wrap;word-wrap:break-word}
.diff-add{background:rgba(46,204,113,.16);color:#7ee787}
.diff-delete{background:rgba(255,107,107,.16);color:#ff8a8a}
.diff-same{color:#e3e8fc}
pre.curl-hint{white-space:pre;word-wrap:normal;background:#091833}
img{max-width:100%;height:auto;border:1px dashed #0abdc6;border-radius:8px}
footer{text-align:center;font-size:.85rem;margin-top:2rem;padding-top:1rem;border-top:1px dashed #0abdc6;color:#e3e8fc;opacity:.8}
.muted{opacity:.7} .expired{color:#ff6b6b}
.shortcut-help{position:fixed;top:1rem;right:1rem;z-index:20;width:min(23rem,calc(100vw - 2rem));max-height:calc(100vh - 2rem);overflow:auto;padding:1rem 1.25rem;background:#091833;border:1px dashed #0abdc6;border-radius:8px;box-shadow:0 0 24px rgba(10,189,198,.35)}
.shortcut-help[hidden]{display:none}
.shortcut-help h2{margin-top:0}
.shortcut-help h3{font-size:1rem;color:#0abdc6;margin:1rem 0 .35rem}
.shortcut-help dl{display:grid;grid-template-columns:auto 1fr;gap:.35rem .75rem;margin:0}
.shortcut-help dt{margin:0;white-space:nowrap}
.shortcut-help dd{margin:0}
.shortcut-help-close{position:absolute;top:.75rem;right:.75rem;font-size:.85rem;padding:.15rem .5rem}
.shortcut-help-open{font-size:.95rem;padding:.25rem .5rem;background:none;border:1px dashed transparent;border-radius:4px;color:#e3e8fc}
.shortcut-help-open:hover{border-color:#0abdc6;box-shadow:0 0 10px rgba(10,189,198,.35)}
kbd{font-family:inherit;font-size:.85rem;padding:.05rem .35rem;border:1px solid #0abdc6;border-radius:4px;background:rgba(19,62,124,.5)}
tr.paste-row.selected td{background:rgba(10,189,198,.18);border-color:#ea00d9}
.command-bar,.find-bar{position:fixed;left:50%;bottom:1rem;transform:translateX(-50%);z-index:30;width:min(40rem,calc(100vw - 2rem));padding:.5rem .75rem;background:#091833;border:1px dashed #0abdc6;border-radius:6px;box-shadow:0 0 18px rgba(10,189,198,.35)}
.command-bar[hidden],.find-bar[hidden]{display:none}
.command-bar form,.find-bar form{display:flex;align-items:center;gap:.35rem;background:none;border:0;border-radius:0;padding:0;margin:0;backdrop-filter:none}
.command-bar label,.find-bar label{color:#0abdc6;font-weight:bold}
.command-bar input,.find-bar input{flex:1;min-width:0}
.command-status{margin:.35rem 0 0;color:#ffb86c;font-size:.9rem}
.command-status[hidden]{display:none}
.find-bar button{padding:.15rem .5rem;font-size:.85rem}
.find-status{color:#0abdc6;font-size:.85rem;white-space:nowrap}
::highlight(dayfly-find){background:rgba(10,189,198,.35)}
::highlight(dayfly-find-current){background:#ea00d9;color:#091833}
@media (max-width:768px){body{padding:12px} header{flex-direction:column} nav{flex-direction:column;align-items:flex-start;gap:.5rem} nav a{font-size:.9rem}}
"#;

/// Progressive enhancement for the combined new-paste form. Without JS the
/// file input and the textarea both work; with JS, dropping or pasting a file
/// fills the input and disables the text fields so the file is what gets
/// submitted. A plain text paste keeps the browser default. On a file
/// submit, the script shows a loading indicator and disables the submit
/// button, so the page does not look idle during the upload.
const DROPZONE_SCRIPT: &str = r#"<script>
(() => {
  const zone = document.getElementById('dropzone');
  const input = document.getElementById('file');
  const status = document.getElementById('file-status');
  const clear = document.getElementById('clear-file');
  const text = document.getElementById('text');
  const filename = document.getElementById('filename');
  const precedence = document.getElementById('file-precedence');
  const submit = document.getElementById('create-submit');
  const loading = document.getElementById('upload-loading');
  const loadingText = document.getElementById('upload-loading-text');
  const form = document.querySelector('form[action="/ui/create"]');
  if (!form || !zone || !input || !status || !clear || !text || !filename || !precedence || !submit || !loading || !loadingText) return;

  const maxBytes = Number(form.dataset.maxFileBytes) || 0;
  const humanSize = (bytes) => {
    const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
    let value = bytes;
    let unit = 0;
    while (value >= 1024 && unit < units.length - 1) {
      value /= 1024;
      unit += 1;
    }
    return (unit === 0 ? value : value.toFixed(1)) + ' ' + units[unit];
  };

  const clipboardFile = (data) => {
    if (!data) return null;
    if (data.files && data.files.length > 0) return data.files[0];
    const items = data.items || [];
    for (let index = 0; index < items.length; index += 1) {
      if (items[index].kind === 'file') {
        const file = items[index].getAsFile();
        if (file) return file;
      }
    }
    return null;
  };

  // The server needs a non-empty filename to accept a file part. A clipboard
  // image or blob can arrive without a name, so give it one.
  const namedFile = (file) => {
    if (file.name) return file;
    try {
      return new File([file], 'clipboard.bin', {
        type: file.type,
        lastModified: file.lastModified,
      });
    } catch (error) {
      return file;
    }
  };

  const show = () => {
    const file = input.files && input.files[0];
    if (file && maxBytes > 0 && file.size > maxBytes) {
      status.textContent = 'File is too large: ' + humanSize(file.size) + ' (limit ' + humanSize(maxBytes) + ')';
      status.classList.add('error');
      input.value = '';
      clear.hidden = true;
      precedence.hidden = true;
      text.disabled = false;
      filename.disabled = false;
      return;
    }
    status.classList.remove('error');
    if (file) {
      status.textContent = 'Selected: ' + file.name;
      clear.hidden = false;
      precedence.hidden = false;
      text.disabled = true;
      filename.disabled = true;
    } else {
      status.textContent = 'No file selected';
      clear.hidden = true;
      precedence.hidden = true;
      text.disabled = false;
      filename.disabled = false;
    }
  };

  const select = (file) => {
    try {
      const transfer = new DataTransfer();
      transfer.items.add(namedFile(file));
      input.files = transfer.files;
      show();
      return true;
    } catch (error) {
      status.textContent = 'This browser cannot select that file; use the file picker.';
      status.classList.add('error');
      return false;
    }
  };

  input.addEventListener('change', show);
  clear.addEventListener('click', () => {
    input.value = '';
    show();
  });
  form.addEventListener('submit', (event) => {
    const file = input.files && input.files[0];
    if (file && maxBytes > 0 && file.size > maxBytes) {
      event.preventDefault();
      status.textContent = 'File is too large: ' + humanSize(file.size) + ' (limit ' + humanSize(maxBytes) + ')';
      status.classList.add('error');
      precedence.hidden = true;
      text.disabled = false;
      filename.disabled = false;
      return;
    }
    if (file) {
      // Show the loading indicator and block a second submit. Only the
      // submit and clear buttons are disabled: a disabled file input
      // would drop the file from the submission.
      loadingText.textContent = 'Uploading ' + file.name + ' (' + humanSize(file.size) + ')…';
      loading.hidden = false;
      submit.disabled = true;
      clear.disabled = true;
    }
  });

  let dragDepth = 0;
  zone.addEventListener('dragenter', (event) => {
    event.preventDefault();
    dragDepth += 1;
    zone.classList.add('dragover');
  });
  zone.addEventListener('dragover', (event) => {
    event.preventDefault();
  });
  zone.addEventListener('dragleave', (event) => {
    event.preventDefault();
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) zone.classList.remove('dragover');
  });
  zone.addEventListener('drop', (event) => {
    event.preventDefault();
    dragDepth = 0;
    zone.classList.remove('dragover');
    const files = event.dataTransfer && event.dataTransfer.files;
    if (!files || files.length === 0) return;
    select(files[0]);
  });

  document.addEventListener('paste', (event) => {
    const file = clipboardFile(event.clipboardData);
    if (!file) return;
    event.preventDefault();
    select(file);
  });

  show();
})();
</script>"#;

/// Keyboard shortcuts shared by every server-rendered page.
///
/// The script ignores keys that start in a text field, so typing in a
/// form or a search box keeps the normal browser behavior. The help
/// pane and the header help button stay hidden until the script runs.
const SHORTCUTS_SCRIPT: &str = r#"<script>
(() => {
  const help = document.getElementById('shortcut-help');
  const openButton = document.getElementById('shortcut-help-open');
  const closeButton = document.getElementById('shortcut-help-close');
  const commandBar = document.getElementById('command-bar');
  const commandForm = document.getElementById('command-form');
  const commandInput = document.getElementById('command-input');
  const commandStatus = document.getElementById('command-status');
  const findBar = document.getElementById('find-bar');
  const findForm = document.getElementById('find-form');
  const findInput = document.getElementById('find-input');
  const findStatus = document.getElementById('find-status');
  const findPrev = document.getElementById('find-prev');
  const findNext = document.getElementById('find-next');
  const findClose = document.getElementById('find-close');
  if (!help || !openButton || !closeButton || !commandBar || !commandForm || !commandInput || !commandStatus) return;
  if (!findBar || !findForm || !findInput || !findStatus || !findPrev || !findNext || !findClose) return;

  const rows = Array.from(document.querySelectorAll('tr.paste-row'));
  const search = document.querySelector('input[name="q"]');
  const form = document.querySelector('form[action="/ui/create"]');
  const copyContent = document.querySelector('.copy-content');
  const copyLink = document.querySelector('.copy-link');
  const metadataToggle = document.getElementById('metadata-toggle');
  const rawLink = document.querySelector('a.button[href^="/raw/"]');
  const listPage = rows.length > 0 || Boolean(search);
  const viewPage = Boolean(copyLink || copyContent || metadataToggle);
  const textPre = () => document.querySelector('.content-box pre');
  const hasCssHighlights = Boolean(window.CSS && window.CSS.highlights && typeof Highlight === 'function');
  let selectedRow = -1;
  let pendingChord = '';
  let pendingTimer = 0;
  let helpReturnFocus = null;
  let commandReturnFocus = null;
  let findReturnFocus = null;
  let findQuery = '';
  let findRanges = [];
  let findIndex = -1;
  let findTruncated = false;
  let findUsedSelection = false;

  openButton.hidden = false;

  const inTextField = (target) => {
    if (!(target instanceof Element)) return false;
    if (target.isContentEditable) return true;
    if (target.closest('textarea, select, [contenteditable]')) return true;
    const input = target.closest('input');
    if (!input) return false;
    const type = (input.getAttribute('type') || 'text').toLowerCase();
    return !['checkbox', 'radio', 'file', 'button', 'submit', 'reset', 'range', 'color'].includes(type);
  };

  const isInteractive = (target) => {
    if (!(target instanceof Element)) return false;
    return Boolean(target.closest('a, button, summary, input, textarea, select, [contenteditable]'));
  };

  const setHelpOpen = (open) => {
    help.hidden = !open;
    openButton.setAttribute('aria-expanded', String(open));
    if (open) {
      helpReturnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      closeButton.focus();
    } else {
      if (help.contains(document.activeElement)) {
        if (helpReturnFocus && document.contains(helpReturnFocus)) {
          helpReturnFocus.focus();
        } else {
          openButton.focus();
        }
      }
      helpReturnFocus = null;
    }
  };

  openButton.addEventListener('click', () => setHelpOpen(help.hidden));
  closeButton.addEventListener('click', () => setHelpOpen(false));

  const setCommandOpen = (open) => {
    if (open) {
      commandReturnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      commandStatus.hidden = true;
      commandStatus.textContent = '';
      commandInput.value = '';
      commandBar.hidden = false;
      commandInput.focus();
    } else {
      commandBar.hidden = true;
      commandStatus.hidden = true;
      commandStatus.textContent = '';
      commandInput.value = '';
      if (commandReturnFocus && document.contains(commandReturnFocus)) {
        commandReturnFocus.focus();
      }
      commandReturnFocus = null;
    }
  };

  const showCommandError = (message) => {
    commandStatus.textContent = message;
    commandStatus.hidden = false;
  };

  const updateViewParam = (name, value) => {
    if (copyLink) {
      const target = new URL(copyLink.dataset.copy, window.location.origin);
      target.searchParams.set(name, value);
      copyLink.dataset.copy = target.pathname + target.search;
    }
    if (rawLink) {
      const target = new URL(rawLink.getAttribute('href'), window.location.origin);
      target.searchParams.set(name, value);
      rawLink.setAttribute('href', target.pathname + target.search);
    }
  };

  const runCommand = (raw) => {
    const trimmed = raw.trim();
    const text = trimmed.toLowerCase();
    if (!text) {
      setCommandOpen(false);
      return;
    }
    const parts = trimmed.split(/\s+/);
    const command = parts[0].toLowerCase();
    if (parts.length === 1) {
      if (command === 'help') {
        setCommandOpen(false);
        setHelpOpen(true);
        return;
      }
      if (command === 'new') {
        window.location.href = '/';
        return;
      }
      if (command === 'pastes') {
        window.location.href = '/pastes';
        return;
      }
      if (command === 'api') {
        window.location.href = '/.well-known/dayfly.json';
        return;
      }
      if (command === 'raw') {
        if (!rawLink) {
          showCommandError('No raw link on this page.');
          return;
        }
        window.location.href = rawLink.href;
        return;
      }
    }
    if (command === 'set' && parts.length === 3 && parts[1].toLowerCase() === 'syntax') {
      const pre = document.querySelector('.content-box pre');
      if (!pre) {
        showCommandError('No text preview on this page.');
        return;
      }
      const url = new URL(window.location.href);
      url.searchParams.set('syntax', parts[2]);
      window.location.assign(url.href);
      return;
    }
    if (command !== 'set' || parts.length !== 2) {
      showCommandError('Unknown command: ' + text);
      return;
    }
    const name = parts[1].toLowerCase();
    if (name === 'number' || name === 'nonumber') {
      const pre = document.querySelector('.content-box pre');
      if (!pre) {
        showCommandError('No text preview on this page.');
        return;
      }
      const want = name === 'number';
      if (pre.classList.contains('numbered') === want) {
        setCommandOpen(false);
        return;
      }
      const url = new URL(window.location.href);
      url.searchParams.set('line_numbers', want ? 'on' : 'off');
      window.location.assign(url.href);
      return;
    }
    if (name === 'wrap' || name === 'nowrap') {
      const pre = document.querySelector('.content-box pre');
      if (!pre) {
        showCommandError('No text preview on this page.');
        return;
      }
      const wrap = name === 'wrap';
      pre.classList.toggle('wrap', wrap);
      pre.classList.toggle('nowrap', !wrap);
      const url = new URL(window.location.href);
      url.searchParams.set('wrap', wrap ? 'on' : 'off');
      window.history.replaceState(null, '', url.href);
      updateViewParam('wrap', wrap ? 'on' : 'off');
      setCommandOpen(false);
      return;
    }
    showCommandError('Unknown command: ' + text);
  };

  commandForm.addEventListener('submit', (event) => {
    event.preventDefault();
    runCommand(commandInput.value);
  });
  commandInput.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      setCommandOpen(false);
    }
  });

  const clearFindHighlights = () => {
    if (hasCssHighlights) {
      CSS.highlights.delete('dayfly-find');
      CSS.highlights.delete('dayfly-find-current');
    } else if (findUsedSelection && window.getSelection) {
      window.getSelection().removeAllRanges();
      findUsedSelection = false;
    }
  };

  const applyFindHighlights = () => {
    if (hasCssHighlights) {
      if (findRanges.length === 0) {
        clearFindHighlights();
        return;
      }
      CSS.highlights.set('dayfly-find', new Highlight(...findRanges));
      if (findIndex >= 0 && findRanges[findIndex]) {
        CSS.highlights.set('dayfly-find-current', new Highlight(findRanges[findIndex]));
      } else {
        CSS.highlights.delete('dayfly-find-current');
      }
      return;
    }
    if (!window.getSelection) return;
    const selection = window.getSelection();
    selection.removeAllRanges();
    findUsedSelection = false;
    if (findIndex >= 0 && findRanges[findIndex]) {
      selection.addRange(findRanges[findIndex].cloneRange());
      findUsedSelection = true;
    }
  };

  const updateFindStatus = () => {
    if (!findInput.value) {
      findStatus.textContent = '';
      return;
    }
    if (!findRanges.length) {
      findStatus.textContent = 'No matches';
      return;
    }
    const suffix = findTruncated ? '+' : '';
    findStatus.textContent = (findIndex + 1) + ' of ' + findRanges.length + suffix;
  };

  const scrollToFindMatch = () => {
    if (findIndex < 0 || !findRanges[findIndex]) return;
    const range = findRanges[findIndex];
    const node = range.startContainer;
    const element = node.nodeType === Node.TEXT_NODE ? node.parentElement : node;
    if (element && typeof element.scrollIntoView === 'function') {
      element.scrollIntoView({ block: 'center', inline: 'nearest' });
    }
  };

  const buildFindRanges = (pre, query) => {
    const walker = document.createTreeWalker(pre, NodeFilter.SHOW_TEXT);
    const nodes = [];
    let text = '';
    let node = walker.nextNode();
    while (node) {
      const value = node.nodeValue || '';
      if (value.length > 0) {
        nodes.push({ node, start: text.length, end: text.length + value.length });
        text += value;
      }
      node = walker.nextNode();
    }
    const escaped = query.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const pattern = new RegExp(escaped, 'gi');
    const ranges = [];
    let match = pattern.exec(text);
    while (match && ranges.length < 500) {
      const start = match.index;
      const end = start + match[0].length;
      let startNode = null;
      let startOffset = 0;
      let endNode = null;
      let endOffset = 0;
      for (const item of nodes) {
        if (!startNode && start >= item.start && start < item.end) {
          startNode = item.node;
          startOffset = start - item.start;
        }
        if (end > item.start && end <= item.end) {
          endNode = item.node;
          endOffset = end - item.start;
          break;
        }
      }
      if (startNode && endNode) {
        const range = document.createRange();
        range.setStart(startNode, startOffset);
        range.setEnd(endNode, endOffset);
        ranges.push(range);
      }
      if (match[0].length === 0) pattern.lastIndex += 1;
      match = pattern.exec(text);
    }
    return { ranges, truncated: Boolean(match) };
  };

  const runFind = (query) => {
    const pre = textPre();
    findQuery = query;
    findRanges = [];
    findIndex = -1;
    findTruncated = false;
    if (pre && query) {
      const result = buildFindRanges(pre, query);
      findRanges = result.ranges;
      findTruncated = result.truncated;
      if (findRanges.length) findIndex = 0;
    }
    applyFindHighlights();
    updateFindStatus();
    scrollToFindMatch();
  };

  const stepFind = (delta) => {
    if (!findRanges.length) return;
    findIndex = (findIndex + delta + findRanges.length) % findRanges.length;
    applyFindHighlights();
    updateFindStatus();
    scrollToFindMatch();
  };

  const repeatFind = (delta) => {
    if (!findQuery) return false;
    if (!findRanges.length) {
      runFind(findQuery);
      if (delta < 0) stepFind(-1);
      return true;
    }
    stepFind(delta);
    return true;
  };

  const setFindOpen = (open) => {
    if (open) {
      findReturnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
      findInput.value = '';
      findQuery = '';
      findRanges = [];
      findIndex = -1;
      findTruncated = false;
      clearFindHighlights();
      updateFindStatus();
      findBar.hidden = false;
      findInput.focus();
    } else {
      findBar.hidden = true;
      clearFindHighlights();
      if (findReturnFocus && document.contains(findReturnFocus)) {
        findReturnFocus.focus();
      }
      findReturnFocus = null;
    }
  };

  findForm.addEventListener('submit', (event) => {
    event.preventDefault();
    stepFind(1);
  });
  findInput.addEventListener('input', () => runFind(findInput.value));
  findInput.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') {
      event.preventDefault();
      event.stopPropagation();
      setFindOpen(false);
    } else if (event.key === 'Enter' && event.shiftKey) {
      event.preventDefault();
      stepFind(-1);
    }
  });
  findPrev.addEventListener('click', () => stepFind(-1));
  findNext.addEventListener('click', () => stepFind(1));
  findClose.addEventListener('click', () => setFindOpen(false));

  const selectRow = (index) => {
    if (rows.length === 0) return;
    const next = Math.max(0, Math.min(rows.length - 1, index));
    rows.forEach((row, position) => row.classList.toggle('selected', position === next));
    selectedRow = next;
    rows[next].scrollIntoView({ block: 'nearest' });
  };

  const deleteSelectedRow = () => {
    if (selectedRow < 0 || !rows[selectedRow]) return;
    const rowForm = rows[selectedRow].querySelector('form[action="/ui/delete"]');
    if (!rowForm) return;
    if (typeof rowForm.requestSubmit === 'function') rowForm.requestSubmit();
    else rowForm.submit();
  };

  const stepRow = (delta) => {
    if (rows.length === 0) return;
    if (selectedRow === -1) {
      selectRow(delta > 0 ? 0 : rows.length - 1);
    } else {
      selectRow(selectedRow + delta);
    }
  };

  const goTop = () => {
    if (listPage && rows.length > 0) {
      selectRow(0);
    }
    window.scrollTo(0, 0);
  };

  const goBottom = () => {
    if (listPage && rows.length > 0) {
      selectRow(rows.length - 1);
    } else {
      window.scrollTo(0, document.documentElement.scrollHeight);
    }
  };

  const clearPending = () => {
    pendingChord = '';
    if (pendingTimer) {
      window.clearTimeout(pendingTimer);
      pendingTimer = 0;
    }
  };

  const startPending = (key) => {
    clearPending();
    pendingChord = key;
    pendingTimer = window.setTimeout(clearPending, 1500);
  };

  document.addEventListener('keydown', (event) => {
    if (event.defaultPrevented || event.isComposing) return;

    // Ctrl+Enter or Cmd+Enter submits the new paste form from any field.
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey) && !event.altKey) {
      if (!form) return;
      const submit = form.querySelector('button[type="submit"]');
      if (submit && submit.disabled) return;
      event.preventDefault();
      if (typeof form.requestSubmit === 'function') {
        form.requestSubmit();
      } else {
        form.submit();
      }
      return;
    }

    if (event.ctrlKey || event.metaKey || event.altKey) return;

    if (event.key === 'Escape') {
      if (!findBar.hidden) {
        event.preventDefault();
        setFindOpen(false);
        return;
      }
      if (!commandBar.hidden) {
        event.preventDefault();
        setCommandOpen(false);
        return;
      }
      if (!help.hidden) {
        event.preventDefault();
        setHelpOpen(false);
        return;
      }
      if (pendingChord) {
        event.preventDefault();
        clearPending();
      }
      return;
    }

    if (inTextField(event.target)) return;

    if (pendingChord) {
      const key = event.key;
      const chord = pendingChord;
      clearPending();
      if (chord === 'g' && (key === 'n' || key === 'p' || key === 'a' || key === 'g')) {
        event.preventDefault();
        if (key === 'n') window.location.href = '/';
        else if (key === 'p') window.location.href = '/pastes';
        else if (key === 'a') window.location.href = '/.well-known/dayfly.json';
        else goTop();
      } else if (chord === 'd' && key === 'd') {
        event.preventDefault();
        deleteSelectedRow();
      }
      return;
    }

    if (event.key === '?') {
      event.preventDefault();
      setHelpOpen(help.hidden);
      return;
    }

    if (!help.hidden) return;

    if (event.key === ':') {
      event.preventDefault();
      setCommandOpen(true);
      return;
    }

    if ((event.key === 'n' || event.key === 'N') && findQuery) {
      event.preventDefault();
      repeatFind(event.key === 'n' ? 1 : -1);
      return;
    }

    if (event.key === 'g') {
      event.preventDefault();
      startPending('g');
      return;
    }

    if (event.key === 'd' && listPage) {
      event.preventDefault();
      startPending('d');
      return;
    }

    if (event.key === 'G') {
      event.preventDefault();
      goBottom();
      return;
    }

    if (event.key === 'j' || event.key === 'k') {
      event.preventDefault();
      const delta = event.key === 'j' ? 1 : -1;
      if (listPage) {
        stepRow(delta);
      } else {
        window.scrollBy(0, delta * 80);
      }
      return;
    }

    if (event.key === '/') {
      if (search) {
        event.preventDefault();
        search.focus();
        if (typeof search.select === 'function') search.select();
        return;
      }
      if (textPre()) {
        event.preventDefault();
        setFindOpen(true);
      }
      return;
    }

    if (event.key === 'Enter' && listPage) {
      if (isInteractive(event.target)) return;
      if (selectedRow >= 0 && rows[selectedRow]) {
        const link = rows[selectedRow].querySelector('a[href^="/view/"]');
        if (link) {
          event.preventDefault();
          link.click();
        }
      }
      return;
    }

    if (event.key === 'c' && viewPage && copyContent) {
      event.preventDefault();
      copyContent.click();
      return;
    }

    if (event.key === 'y' && viewPage && copyLink) {
      event.preventDefault();
      copyLink.click();
      return;
    }

    if (event.key === 'm' && metadataToggle) {
      event.preventDefault();
      metadataToggle.click();
      return;
    }

    if (event.key === 'r' && rawLink) {
      event.preventDefault();
      rawLink.click();
    }
  });
})();
</script>"#;

/// Nav items in display order: `(href, label)`.
const NAV_ITEMS: [(&str, &str); 3] = [
    ("/", "new paste"),
    ("/pastes", "current pastes"),
    ("/.well-known/dayfly.json", "api description"),
];

/// Build one page. `active` names the nav href for the current page, and
/// `show_heading` controls the `<h1>`. Pages that repeat a nav label keep
/// the heading off.
/// Copy the current view URL or the paste body to the clipboard.
///
/// The copy buttons start hidden and the script unhides them, so a
/// browser without JavaScript never shows an inert control.
const COPY_LINK_SCRIPT: &str = r#"<script>
(() => {
  const copyText = async (text) => {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      const area = document.createElement('textarea');
      area.value = text;
      area.style.position = 'fixed';
      area.style.opacity = '0';
      document.body.appendChild(area);
      area.select();
      let ok = false;
      try { ok = document.execCommand('copy'); } catch { ok = false; }
      area.remove();
      return ok;
    }
  };

  const flash = (button, label) => {
    const old = button.textContent;
    button.textContent = label;
    setTimeout(() => { button.textContent = old; }, 1500);
  };

  const link = document.querySelector('.copy-link');
  if (link) {
    link.hidden = false;
    link.addEventListener('click', async () => {
      const url = new URL(link.dataset.copy, location.origin).href;
      flash(link, (await copyText(url)) ? 'Copied' : 'Copy failed');
    });
  }

  document.querySelectorAll('.copy-content').forEach((button) => {
    button.hidden = false;
    button.addEventListener('click', async () => {
      const pre = button.parentElement.querySelector('pre');
      if (!pre) return;
      flash(button, (await copyText(pre.textContent)) ? 'Copied' : 'Copy failed');
    });
  });
})();
</script>"#;

/// Which page-specific shortcut group the help pane shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageKind {
    Other,
    NewPaste,
    List,
    View,
}

fn motion_shortcuts() -> &'static str {
    r#"<section><h3>Page motions</h3><dl>
<dt><kbd>j</kbd> / <kbd>k</kbd></dt><dd>Scroll down or up</dd>
<dt><kbd>g</kbd> <kbd>g</kbd></dt><dd>Go to the top</dd>
<dt><kbd>G</kbd></dt><dd>Go to the bottom</dd>
</dl></section>"#
}

/// Build the hidden keyboard shortcut help pane for one page.
fn shortcut_help(kind: PageKind, body: &str) -> String {
    let mut sections = String::from(
        r#"<section><h3>Global</h3><dl>
<dt><kbd>?</kbd></dt><dd>Show or close this help pane</dd>
<dt><kbd>:</kbd></dt><dd>Open command mode</dd>
<dt><kbd>g</kbd> <kbd>n</kbd></dt><dd>Open the new paste page</dd>
<dt><kbd>g</kbd> <kbd>p</kbd></dt><dd>Open the current pastes page</dd>
<dt><kbd>g</kbd> <kbd>a</kbd></dt><dd>Open the API description</dd>
<dt><kbd>Esc</kbd></dt><dd>Close this pane or clear a pending key</dd>
</dl></section>"#,
    );
    match kind {
        PageKind::NewPaste => {
            sections.push_str(
                r#"<section><h3>New paste</h3><dl>
<dt><kbd>Ctrl</kbd>+<kbd>Enter</kbd> or <kbd>Cmd</kbd>+<kbd>Enter</kbd></dt><dd>Create the paste</dd>
</dl></section>"#,
            );
            sections.push_str(motion_shortcuts());
        }
        PageKind::List => {
            sections.push_str(
                r#"<section><h3>Current pastes</h3><dl>
<dt><kbd>j</kbd> / <kbd>k</kbd></dt><dd>Select the next or previous paste</dd>
<dt><kbd>g</kbd> <kbd>g</kbd> / <kbd>G</kbd></dt><dd>Select the first or last paste</dd>
<dt><kbd>Enter</kbd></dt><dd>Open the selected paste</dd>
<dt><kbd>d</kbd> <kbd>d</kbd></dt><dd>Delete the selected paste</dd>
<dt><kbd>/</kbd></dt><dd>Focus the search field</dd>
</dl></section>"#,
            );
        }
        PageKind::View => {
            sections.push_str("<section><h3>View</h3><dl>");
            if body.contains("class=\"copy-content\"") {
                sections.push_str("<dt><kbd>c</kbd></dt><dd>Copy the paste content</dd>");
            }
            sections.push_str(
                "<dt><kbd>y</kbd></dt><dd>Copy the paste link</dd>\
                 <dt><kbd>m</kbd></dt><dd>Open or close the metadata panel</dd>\
                 <dt><kbd>r</kbd></dt><dd>Open the raw paste</dd>",
            );
            if body.contains("<pre") {
                sections.push_str(
                    "<dt><kbd>/</kbd></dt><dd>Find in the paste</dd>\
                     <dt><kbd>n</kbd> / <kbd>N</kbd></dt><dd>Go to the next or previous match</dd>",
                );
            }
            sections.push_str("</dl></section>");
            sections.push_str(motion_shortcuts());
        }
        PageKind::Other => {
            sections.push_str(motion_shortcuts());
        }
    }
    let mut commands = String::from(
        r#"<section><h3>Commands</h3><dl>
<dt><kbd>:help</kbd></dt><dd>Show or close this help pane</dd>
<dt><kbd>:new</kbd></dt><dd>Open the new paste page</dd>
<dt><kbd>:pastes</kbd></dt><dd>Open the current pastes page</dd>
<dt><kbd>:api</kbd></dt><dd>Open the API description</dd>"#,
    );
    if kind == PageKind::View {
        commands.push_str("<dt><kbd>:raw</kbd></dt><dd>Open the raw paste</dd>");
    }
    if kind == PageKind::View && body.contains("<pre") {
        commands.push_str(
            "<dt><kbd>:set number</kbd></dt><dd>Show line numbers</dd>\
             <dt><kbd>:set nonumber</kbd></dt><dd>Hide line numbers</dd>\
             <dt><kbd>:set wrap</kbd></dt><dd>Wrap long lines</dd>\
             <dt><kbd>:set nowrap</kbd></dt><dd>Do not wrap long lines</dd>\
             <dt><kbd>:set syntax &lt;language&gt;</kbd></dt><dd>Set the syntax highlighter</dd>",
        );
    }
    commands.push_str("</dl></section>");
    sections.push_str(&commands);
    format!(
        "<aside id=\"shortcut-help\" class=\"shortcut-help\" aria-labelledby=\"shortcut-help-title\" hidden>\
         <button type=\"button\" id=\"shortcut-help-close\" class=\"shortcut-help-close\" aria-label=\"Close keyboard shortcuts\">Close</button>\
         <h2 id=\"shortcut-help-title\">Keyboard shortcuts</h2>{sections}</aside>"
    )
}

/// Build one page. `active` names the nav href for the current page, and
/// `show_heading` controls the `<h1>`. Pages that repeat a nav label keep
/// the heading off.
///
/// Every page carries `Cache-Control: private, no-store`. Pages render
/// paste content, and some show a one-time paste token, so no cache may
/// store them.
fn page(
    footer: &Footer,
    title: &str,
    active: Option<&str>,
    show_heading: bool,
    kind: PageKind,
    body: &str,
) -> Response {
    let title = html_escape(title);
    let nav: String = NAV_ITEMS
        .iter()
        .map(|(href, label)| nav_link(href, label, active))
        .collect();
    let heading = if show_heading {
        format!("<h1>{title}</h1>\n")
    } else {
        String::new()
    };
    let help = shortcut_help(kind, body);
    let footer = footer.render();
    let command_bar = "<div class=\"command-bar\" id=\"command-bar\" hidden>\
         <form id=\"command-form\"><label for=\"command-input\">:</label>\
         <input type=\"text\" id=\"command-input\" name=\"command\" autocomplete=\"off\" spellcheck=\"false\" aria-label=\"Command\">\
         </form><p class=\"command-status\" id=\"command-status\" aria-live=\"polite\" hidden></p>\
         </div>";
    let find_bar = "<div class=\"find-bar\" id=\"find-bar\" hidden>\
         <form id=\"find-form\" autocomplete=\"off\"><label for=\"find-input\">/</label>\
         <input type=\"text\" id=\"find-input\" name=\"find\" autocomplete=\"off\" spellcheck=\"false\" aria-label=\"Find in the paste\">\
         <span class=\"find-status\" id=\"find-status\" aria-live=\"polite\"></span>\
         <button type=\"button\" id=\"find-prev\" aria-label=\"Previous match\">Prev</button>\
         <button type=\"button\" id=\"find-next\" aria-label=\"Next match\">Next</button>\
         <button type=\"button\" id=\"find-close\" aria-label=\"Close find bar\">Close</button>\
         </form></div>";
    let mut response = Html(format!(
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n<title>{title} — dayfly</title>\n<style>{CSS}</style>\n</head>\n<body>\n<header><nav><span class=\"prompt\">~/dayfly $</span>{nav}<button type=\"button\" id=\"shortcut-help-open\" class=\"shortcut-help-open\" aria-controls=\"shortcut-help\" aria-expanded=\"false\" hidden>?</button></nav></header>\n{heading}{body}\n{command_bar}\n{find_bar}\n{help}\n{SHORTCUTS_SCRIPT}\n<footer>{footer}</footer>\n</body>\n</html>\n"
    ))
    .into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    apply_ui_security_headers(&mut response);
    response
}

/// Footer content derived from the active configuration.
///
/// The default is `dayfly — internal use only`. A configured site name
/// replaces that text. An optional contact and acceptable-use link follow
/// the site name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Footer {
    site_name: Option<String>,
    contact: Option<String>,
    aup_url: Option<String>,
}

impl Footer {
    pub(crate) fn from_config(config: &Config) -> Self {
        Self {
            site_name: config.site_name.clone(),
            contact: config.contact.clone(),
            aup_url: config.aup_url.clone(),
        }
    }

    /// Render the footer as HTML.
    fn render(&self) -> String {
        let mut parts = vec![match &self.site_name {
            Some(name) => html_escape(name),
            None => "dayfly — internal use only".to_string(),
        }];
        if let Some(contact) = &self.contact {
            parts.push(contact_html(contact));
        }
        if let Some(url) = &self.aup_url {
            let url = html_escape(url);
            parts.push(format!("<a href=\"{url}\">acceptable use</a>"));
        }
        parts.push("&copy; 2026 suorcd".to_string());
        parts.join(" · ")
    }
}

/// Render a contact as a link when it has a known form.
fn contact_html(contact: &str) -> String {
    let escaped = html_escape(contact);
    if contact.starts_with("http://") || contact.starts_with("https://") {
        format!("<a href=\"{escaped}\">{escaped}</a>")
    } else if contact.contains('@') && !contact.chars().any(char::is_whitespace) {
        format!("<a href=\"mailto:{escaped}\">{escaped}</a>")
    } else {
        escaped
    }
}

fn nav_link(href: &str, label: &str, active: Option<&str>) -> String {
    if active == Some(href) {
        format!("<a href=\"{href}\" class=\"active\" aria-current=\"page\">{label}</a>")
    } else {
        format!("<a href=\"{href}\">{label}</a>")
    }
}

/// A themed 404 page for a path that matches no route.
pub(crate) fn not_found_page(footer: &Footer, path: &str) -> Response {
    let path = html_escape(path);
    let body = format!(
        "<div class=\"not-found\">\
         <h1 class=\"not-found-code\">404</h1>\
         <h2>Sector not found</h2>\
         <pre class=\"not-found-log\"><span class=\"nf-user\">~/dayfly</span> $ cd {path}\n\
<span class=\"nf-error\">bash: cd: {path}: No such file or directory</span>\n\
\n\
<span class=\"nf-user\">~/dayfly</span> $ cat page.html\n\
<span class=\"nf-error\">cat: page.html: No such file or directory</span>\n\
\n\
<span class=\"nf-muted\">Initiating deep bucket scan...</span>\n\
<span class=\"nf-muted\">Scanning objects.......... [FAILED]</span>\n\
<span class=\"nf-warn\">Error 404: The requested resource has been wiped, relocated, or never existed.</span>\n\
\n\
<span class=\"nf-user\">~/dayfly</span> $ <span class=\"nf-cursor\">_</span></pre>\
         <a class=\"button\" href=\"/\">cd /</a>\
         </div>"
    );
    page(footer, "Not found", None, false, PageKind::Other, &body)
}

/// A styled 405 page for a path that does not accept the method.
pub(crate) fn method_not_allowed_page(footer: &Footer, path: &str) -> Response {
    page(
        footer,
        "Method not allowed",
        None,
        true,
        PageKind::Other,
        &format!(
            "<p>This method is not allowed for <code>{}</code>.</p>\
             <p><a href=\"/\">Back</a></p>",
            html_escape(path)
        ),
    )
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
        .replace('\r', "&#13;")
}

/// Truncate a filename in the middle and keep the extension.
///
/// A name of 25 characters or fewer stays unchanged. A longer name
/// keeps the first 15 characters, an ellipsis, and the last 10
/// characters.
fn middle_truncate_filename(name: &str) -> String {
    const MAX_CHARS: usize = 25;
    const HEAD_CHARS: usize = 15;
    const TAIL_CHARS: usize = 10;
    let chars: Vec<char> = name.chars().collect();
    if chars.len() <= MAX_CHARS {
        return name.to_string();
    }
    let head: String = chars[..HEAD_CHARS].iter().collect();
    let tail: String = chars[chars.len() - TAIL_CHARS..].iter().collect();
    format!("{head}…{tail}")
}

/// Render the filename cell: full name in the tooltip, short name on screen.
fn filename_cell(filename: Option<&str>) -> String {
    match filename {
        Some(name) => format!(
            "<td class=\"filename-cell\" title=\"{}\">{}</td>",
            html_escape(name),
            html_escape(&middle_truncate_filename(name))
        ),
        None => "<td class=\"filename-cell\">—</td>".to_string(),
    }
}

/// Shell examples for the new-paste page.
///
/// The base URL is the configured public base, or the request base when
/// the request came through a trusted proxy. Without either, the page
/// shows no examples. The bearer value stays an environment
/// placeholder: the configured token never appears in the page.
fn curl_hint(base: &str, bearer: bool) -> String {
    let auth = if bearer {
        "-H \"Authorization: Bearer $DAYFLY_HTTP_BEARER_TOKEN\" "
    } else {
        ""
    };
    let commands = format!(
        "BASE={base}\n\
         curl -sS {auth}--data-binary @note.txt \"$BASE/upload\"\n\
         cat error.log | curl -sS {auth}--data-binary @- \"$BASE/upload\"\n\
         curl -sS {auth}--data-binary @report.pdf -H \"X-Filename: report.pdf\" \"$BASE/upload\"\n\
         curl -sS {auth}-H \"Accept: application/json\" -H \"X-TTL: 1h\" --data-binary @note.txt \"$BASE/upload\""
    );
    format!(
        "<details class=\"cli-hint\"><summary>cli</summary>\n\
         <pre class=\"curl-hint\">{}</pre>\n\
         </details>\n",
        html_escape(&commands)
    )
}

/// Split a byte count into a rounded whole value and its unit.
///
/// Byte counts below 1 KiB stay exact. Larger counts round to the
/// nearest whole unit, and a rounded 1024 moves to the next unit.
fn human_size_parts(size: u64) -> (u64, &'static str) {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = size as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        return (size, UNITS[0]);
    }
    let mut value = (v + 0.5).floor() as u64;
    if value == 1024 && unit < UNITS.len() - 1 {
        value = 1;
        unit += 1;
    }
    (value, UNITS[unit])
}

fn human_size(size: u64) -> String {
    let (value, unit) = human_size_parts(size);
    format!("{value} {unit}")
}

fn fmt_dt(dt: Option<DateTime<Utc>>) -> String {
    dt.map(|d| d.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| "—".to_string())
}

/// Whole days remaining until expiry, zero-padded for the table.
///
/// Consistent with the API's read-time expiry check: an object past its
/// `expires_at` is expired, even if it is still physically in the bucket.
fn days_remaining(expires_at: Option<DateTime<Utc>>) -> String {
    let Some(exp) = expires_at else {
        return "—".to_string();
    };
    let now = Utc::now();
    if exp <= now {
        return "expired".to_string();
    }
    let secs = (exp - now).num_seconds();
    // Ceiling division, in stable Rust (div_ceil is still unstable).
    let days = (secs + 86_400 - 1) / 86_400;
    format!("{days:02}")
}

/// Days remaining with the unit, for the view page.
fn days_remaining_label(expires_at: Option<DateTime<Utc>>) -> String {
    let value = days_remaining(expires_at);
    match value.as_str() {
        "expired" | "—" => value,
        "01" => format!("{value} day"),
        _ => format!("{value} days"),
    }
}

fn ttl_options(config: &Config, selected: u32) -> String {
    let mut days = config.ttl_choices.clone();
    if !days.contains(&selected) {
        // The configured default can be any positive day count. Render it
        // even when it is not one of the common choices, so the browser
        // cannot silently fall back to the first option.
        days.push(selected);
        days.sort_unstable();
    }
    let mut out = String::new();
    for days in days {
        let sel = if days == selected { " selected" } else { "" };
        out.push_str(&format!(
            "<option value=\"{days}\"{sel}>{days} day{}</option>",
            if days == 1 { "" } else { "s" }
        ));
    }
    out
}

/// Return true when the request's `Origin`, or its fallback `Referer`,
/// has the same authority as the `Host` header.
///
/// The browser write routes use this check. Only absolute
/// `http://` and `https://` values are accepted. The authority
/// comparison ignores ASCII case, and a missing port uses the scheme's
/// default port.
fn same_origin_allowed(headers: &HeaderMap) -> bool {
    let Some(host) = headers
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok())
    else {
        return false;
    };

    let candidate = match headers.get(ORIGIN) {
        Some(value) => match value.to_str() {
            Ok(value) => value,
            Err(_) => return false,
        },
        None => match headers.get(REFERER).and_then(|value| value.to_str().ok()) {
            Some(value) => value,
            None => return false,
        },
    };

    let Ok(uri) = candidate.parse::<Uri>() else {
        return false;
    };
    let Some(scheme) = uri.scheme_str() else {
        return false;
    };
    let is_https = scheme.eq_ignore_ascii_case("https");
    if !is_https && !scheme.eq_ignore_ascii_case("http") {
        return false;
    }
    let Some(authority) = uri.authority() else {
        return false;
    };
    if authority.as_str().contains('@') {
        return false;
    }
    let default_port = if is_https { 443 } else { 80 };
    authority.host().eq_ignore_ascii_case(host.host())
        && authority.port_u16().unwrap_or(default_port) == host.port_u16().unwrap_or(default_port)
}

/// Allow API writes from non-browser clients, but reject a browser request
/// whose `Origin` or `Referer` does not match `Host`.
///
/// A request with neither header has no browser origin information, so curl
/// and other non-browser clients keep working. A browser form normally sends
/// at least one of the two headers.
pub(crate) fn api_write_allowed(headers: &HeaderMap) -> bool {
    if headers.get(ORIGIN).is_none() && headers.get(REFERER).is_none() {
        return true;
    }
    same_origin_allowed(headers)
}

fn forbidden_page() -> Response {
    let mut response = (
        StatusCode::FORBIDDEN,
        Html("<p>Forbidden: the request origin does not match the Host header.</p>".to_string()),
    )
        .into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    response
}

async fn index_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: Request,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, &headers) {
        return resp;
    }
    let peer_trusted = peer_is_trusted(&req, &store.config);
    let footer = Footer::from_config(&store.config);
    let default_ttl = store.config.default_ttl_days;
    let max_file_bytes = store.config.max_file_paste_bytes();
    let max_file_human = human_size(max_file_bytes);
    let mut body = format!(
        r#"<form method="post" action="/ui/create" enctype="multipart/form-data" data-max-file-bytes="{max_file_bytes}">
<p><label>Text<br><textarea name="text" id="text" autofocus></textarea></label></p>
<div class="optional-bar">
<p><label>Keep for <select name="ttl_days">{}</select></label> <span class="hint" title="The selector uses whole days. API clients can send a sub-day TTL with X-TTL. Expiry is checked on read; the bucket sweeper is day-rounded. The bucket itself is private; only this binary talks to Garage.">i</span></p>
<input type="checkbox" id="optional-toggle" class="optional-toggle">
<label for="optional-toggle" class="optional-label">More details</label>
<div class="optional-panel">
<div class="form-row">
<p><label>Filename (optional, text only) <input type="text" name="filename" id="filename"></label></p>
<p><label>Title (optional) <input type="text" name="title" id="title"></label></p>
<p><label>Tags (optional, comma separated) <input type="text" name="tags" id="tags"></label></p>
</div>
</div>
</div>
<p class="muted" id="file-precedence" hidden>A selected file takes precedence and disables the text fields.</p>
<div class="form-actions">
<label class="dropzone compact" id="dropzone">
<input type="file" name="file" id="file" aria-label="Choose a file">
<span class="dropzone-line"><span class="dropzone-title">Drop or paste a file</span><span class="muted">or click to choose one</span></span>
<span class="badge" id="file-status" aria-live="polite" aria-atomic="true">No file selected</span>
<span class="muted dropzone-limit">Max file size: {max_file_human}.</span>
</label>
<button type="button" id="clear-file" hidden>Remove file</button>
<button type="submit" id="create-submit">Create paste</button>
</div>
<p class="upload-loading" id="upload-loading" hidden><span class="spinner" aria-hidden="true"></span><span id="upload-loading-text" aria-live="polite">Uploading…</span></p>
</form>"#,
        ttl_options(&store.config, default_ttl),
    );
    body.push_str(DROPZONE_SCRIPT);
    if let Some(base) = public_base(&headers, &store.config, peer_trusted) {
        body.push_str(&curl_hint(&base, store.config.http_bearer_token.is_some()));
    }
    page(
        &footer,
        "New paste",
        Some("/"),
        false,
        PageKind::NewPaste,
        &body,
    )
    .into_response()
}

#[derive(Debug, Deserialize)]
struct TextForm {
    text: String,
    filename: Option<String>,
    title: Option<String>,
    tags: Option<String>,
    ttl_days: Option<u32>,
}

async fn text_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    client: Option<Extension<ClientAddr>>,
    Form(form): Form<TextForm>,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_auth(&store, &headers) {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let created_by = client.map(|Extension(address)| address.0.to_string());
    let filename = form.filename.filter(|f| !f.trim().is_empty());
    let footer = Footer::from_config(&store.config);
    let ttl = match form.ttl_days {
        Some(days) => match Ttl::checked_days(days) {
            Ok(ttl) => Some(ttl),
            Err(e) => return bad_request_page(&footer, &e.to_string()),
        },
        None => None,
    };
    let fields = PasteFields {
        filename,
        content_type: None,
        title: form.title,
        tags: form.tags.as_deref().map(split_tags).unwrap_or_default(),
        created_by,
    };
    match store
        .store_text_with_fields(form.text.as_bytes(), &fields, ttl)
        .await
    {
        Ok(stored) => created_response(&stored, &store, &footer),
        Err(e) => error_page(&footer, e),
    }
}

fn error_page(footer: &Footer, e: StoreError) -> Response {
    let status = status_for(&e);
    let msg = match &e {
        StoreError::TooLarge { limit } => {
            format!("payload too large: limit is {}", human_size(*limit))
        }
        _ => e.to_string(),
    };
    (
        status,
        page(
            footer,
            "Error",
            None,
            true,
            PageKind::Other,
            &format!("<p>{}</p><p><a href=\"/\">Back</a></p>", html_escape(&msg)),
        ),
    )
        .into_response()
}

/// A clear 401 page instead of an empty table that looks like "no pastes".
fn unauthorized_page(footer: &Footer, message: &str) -> Response {
    (
        StatusCode::UNAUTHORIZED,
        page(
            footer,
            "Unauthorized",
            None,
            true,
            PageKind::Other,
            &format!(
                "<p>{}</p><p><a href=\"/\">Back</a></p>",
                html_escape(message)
            ),
        ),
    )
        .into_response()
}

/// A malformed multipart body is a client error, not a missing field.
fn bad_request_page(footer: &Footer, message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        page(
            footer,
            "Error",
            None,
            true,
            PageKind::Other,
            &format!(
                "<p>{}</p><p><a href=\"/\">Back</a></p>",
                html_escape(message)
            ),
        ),
    )
        .into_response()
}

/// Pick the word alias when the human UI is configured to show words,
/// otherwise the canonical ID. Legacy objects without an alias fall back to
/// the ID either way.
fn stored_view_target(stored: &StoredPaste, show_words: bool) -> String {
    let name = if show_words {
        stored.words.as_deref().unwrap_or(&stored.id)
    } else {
        &stored.id
    };
    format!("/view/{name}")
}

/// Show the one-time paste token after a browser create.
///
/// A redirect would lose the token, and the store keeps only its SHA-256.
/// When `paste_tokens` is off, or the store returned no token, the caller
/// gets the usual redirect.
fn created_response(stored: &StoredPaste, store: &Store, footer: &Footer) -> Response {
    let target = stored_view_target(stored, store.config.show_words);
    let Some(token) = stored.paste_token.as_deref() else {
        return Redirect::to(&target).into_response();
    };
    let id = html_escape(&stored.id);
    let token = html_escape(token);
    let target = html_escape(&target);
    let body = format!(
        "<p>The paste token is shown once. Store it now. It cannot be recovered.</p>\
         <p>Paste token: <code id=\"paste-token\">{token}</code></p>\
         <p>View URL: <a href=\"{target}\">{target}</a></p>\
         <form method=\"post\" action=\"/ui/delete\">\
         <input type=\"hidden\" name=\"id\" value=\"{id}\">\
         <input type=\"hidden\" name=\"paste_token\" value=\"{token}\">\
         <button type=\"submit\">Delete this paste</button></form>"
    );
    page(footer, "Paste created", None, true, PageKind::Other, &body)
}

/// Reject an obviously oversized multipart request from its Content-Length
/// before the handler reads the body. The multipart envelope and text field
/// add overhead, so this is a coarse upper bound; the streaming cap remains
/// authoritative.
fn multipart_length_allows(store: &Store, headers: &HeaderMap) -> bool {
    let Some(length) = headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())
    else {
        return true;
    };
    let max_request = store
        .config
        .max_file_paste_bytes()
        .saturating_add(store.config.max_text_paste_bytes())
        .saturating_add(1024 * 1024);
    length <= max_request
}

/// Stream one multipart file part into the store. The caller decides the
/// error page; this keeps the upload and combined-create handlers on one
/// streaming path.
async fn store_file_field(
    store: &Store,
    field: axum::extract::multipart::Field<'_>,
    fields: &PasteFields,
    ttl: Option<Ttl>,
) -> Result<StoredPaste, StoreError> {
    let field_content_type = field.content_type().map(|s| s.to_string());
    let part_filename = field.file_name().map(|s| s.to_string());
    let filename = part_filename.or_else(|| fields.filename.clone());
    let max_bytes = store.config.max_bytes_for_upload(filename.as_deref());
    let body_read_timeout = store.config.http_body_read_timeout_seconds;
    let stream = futures::stream::unfold(field, move |mut f| async move {
        let chunk = if body_read_timeout == 0 {
            f.chunk().await.map_err(|_| StoreError::RequestBody)
        } else {
            match tokio::time::timeout(Duration::from_secs(body_read_timeout), f.chunk()).await {
                Ok(Ok(chunk)) => Ok(chunk),
                Ok(Err(_)) => Err(StoreError::RequestBody),
                Err(_) => Err(StoreError::RequestTimeout(
                    "request body read timed out".to_string(),
                )),
            }
        };
        match chunk {
            Ok(Some(chunk)) => Some((Ok(chunk), f)),
            Ok(None) => None,
            Err(e) => Some((Err(e), f)),
        }
    });
    let fields = PasteFields {
        filename,
        content_type: field_content_type.or_else(|| fields.content_type.clone()),
        title: fields.title.clone(),
        tags: fields.tags.clone(),
        created_by: fields.created_by.clone(),
    };
    store
        .store_stream_with_fields(Box::pin(stream), &fields, ttl, None, max_bytes)
        .await
}

/// Read a multipart text field into memory, bounded by the same text cap as
/// the API. This is the combined form's textarea, not a small metadata field.
async fn read_text_field(
    mut field: axum::extract::multipart::Field<'_>,
    limit: usize,
    state: &AppState,
    timeout_seconds: u64,
) -> Result<(Vec<u8>, Vec<BufferedBytesGuard>), MultipartFieldError> {
    let mut bytes = Vec::new();
    let mut guards = Vec::new();
    loop {
        let chunk = if timeout_seconds == 0 {
            field
                .chunk()
                .await
                .map_err(|e| MultipartFieldError::Malformed(e.to_string()))?
        } else {
            match tokio::time::timeout(Duration::from_secs(timeout_seconds), field.chunk()).await {
                Ok(result) => result.map_err(|e| MultipartFieldError::Malformed(e.to_string()))?,
                Err(_) => return Err(MultipartFieldError::Timeout),
            }
        };
        let Some(chunk) = chunk else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(MultipartFieldError::TooLarge);
        }
        let Some(guard) = state.reserve_buffered(chunk.len() as u64) else {
            return Err(MultipartFieldError::BufferedLimit);
        };
        guards.push(guard);
        bytes.extend_from_slice(&chunk);
    }
    Ok((bytes, guards))
}

async fn upload_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    client: Option<Extension<ClientAddr>>,
    mut multipart: Multipart,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_auth(&store, &headers) {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let created_by = client.map(|Extension(address)| address.0.to_string());
    let footer = Footer::from_config(&store.config);
    if !multipart_length_allows(&store, &headers) {
        return error_page(
            &footer,
            StoreError::TooLarge {
                limit: store.config.max_file_paste_bytes(),
            },
        );
    }
    let mut ttl: Option<Ttl> = None;
    let mut fields = PasteFields {
        created_by,
        ..PasteFields::default()
    };
    let body_read_timeout = store.config.http_body_read_timeout_seconds;
    // Stream the file field inside the loop, not moved out of it: an
    // axum Field borrows its Multipart, so holding it across a
    // next_field call does not compile (see http.rs for the same note).
    loop {
        let next_field = if body_read_timeout == 0 {
            multipart.next_field().await
        } else {
            match tokio::time::timeout(
                Duration::from_secs(body_read_timeout),
                multipart.next_field(),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
            }
        };
        let field = match next_field {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return bad_request_page(&footer, &format!("invalid multipart body: {e}")),
        };
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            return match store_file_field(&store, field, &fields, ttl).await {
                Ok(stored) => created_response(&stored, &store, &footer),
                Err(e) => error_page(&footer, e),
            };
        }
        if name == "title" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => fields.title = Some(value),
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            }
            continue;
        }
        if name == "tags" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => fields.tags = split_tags(&value),
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            }
            continue;
        }
        if name == "filename" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => {
                    fields.filename = if value.trim().is_empty() {
                        None
                    } else {
                        Some(value)
                    };
                }
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            }
            continue;
        }
        if name == "ttl_days" {
            match read_metadata_field(field, body_read_timeout).await {
                Ok(text) => match Ttl::parse_days(&text) {
                    Ok(parsed) => ttl = Some(parsed),
                    Err(e) => return bad_request_page(&footer, &e.to_string()),
                },
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            }
        }
    }
    error_page(
        &footer,
        StoreError::InvalidId("upload requires a 'file' field".into()),
    )
}

/// Combined browser create route: one multipart form carries the TTL, an
/// optional file, and an optional text body. A selected file wins; otherwise
/// the text is stored with the same cap as the API.
async fn create_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    client: Option<Extension<ClientAddr>>,
    mut multipart: Multipart,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_auth(&store, &headers) {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let created_by = client.map(|Extension(address)| address.0.to_string());
    let footer = Footer::from_config(&store.config);
    if !multipart_length_allows(&store, &headers) {
        return error_page(
            &footer,
            StoreError::TooLarge {
                limit: store.config.max_file_paste_bytes(),
            },
        );
    }

    let mut ttl: Option<Ttl> = None;
    let mut text: Option<Vec<u8>> = None;
    let mut text_filename: Option<String> = None;
    let mut title: Option<String> = None;
    let mut tags: Vec<String> = Vec::new();
    let text_limit = usize::try_from(store.config.max_text_paste_bytes()).unwrap_or(usize::MAX);
    let body_read_timeout = store.config.http_body_read_timeout_seconds;
    let mut text_guards: Vec<BufferedBytesGuard> = Vec::new();

    loop {
        let next_field = if body_read_timeout == 0 {
            multipart.next_field().await
        } else {
            match tokio::time::timeout(
                Duration::from_secs(body_read_timeout),
                multipart.next_field(),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
            }
        };
        let field = match next_field {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(e) => return bad_request_page(&footer, &format!("invalid multipart body: {e}")),
        };
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "ttl_days" => match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => match Ttl::parse_days(&value) {
                    Ok(parsed) => ttl = Some(parsed),
                    Err(e) => return bad_request_page(&footer, &e.to_string()),
                },
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            },
            "filename" => match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => {
                    text_filename = if value.trim().is_empty() {
                        None
                    } else {
                        Some(value)
                    };
                }
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            },
            "title" => match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => title = Some(value),
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            },
            "tags" => match read_metadata_field(field, body_read_timeout).await {
                Ok(value) => tags = split_tags(&value),
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: MULTIPART_METADATA_MAX_BYTES as u64,
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            },
            "text" => match read_text_field(field, text_limit, &state, body_read_timeout).await {
                Ok((bytes, guards)) => {
                    text = Some(bytes);
                    text_guards = guards;
                }
                Err(MultipartFieldError::TooLarge) => {
                    return error_page(
                        &footer,
                        StoreError::TooLarge {
                            limit: store.config.max_text_paste_bytes(),
                        },
                    );
                }
                Err(MultipartFieldError::Timeout) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
                Err(MultipartFieldError::BufferedLimit) => {
                    return crate::http::buffered_limit_response();
                }
                Err(MultipartFieldError::Malformed(message)) => {
                    return bad_request_page(
                        &footer,
                        &format!("invalid multipart body: {message}"),
                    );
                }
            },
            "file" => {
                // An empty file input may arrive as a part with no filename.
                // Treat that as "no file" so a text paste still works.
                if !field.file_name().is_some_and(|name| !name.is_empty()) {
                    continue;
                }
                let fields = PasteFields {
                    filename: text_filename.clone(),
                    content_type: None,
                    title: title.clone(),
                    tags: tags.clone(),
                    created_by: created_by.clone(),
                };
                return match store_file_field(&store, field, &fields, ttl).await {
                    Ok(stored) => created_response(&stored, &store, &footer),
                    Err(e) => error_page(&footer, e),
                };
            }
            _ => {}
        }
    }

    let Some(bytes) = text else {
        return bad_request_page(&footer, "provide text or a file");
    };
    if bytes.is_empty() {
        return bad_request_page(&footer, "provide text or a file");
    }
    let fields = PasteFields {
        filename: text_filename,
        content_type: None,
        title,
        tags,
        created_by,
    };
    let response = match store.store_text_with_fields(&bytes, &fields, ttl).await {
        Ok(stored) => created_response(&stored, &store, &footer),
        Err(e) => error_page(&footer, e),
    };
    // Keep the reserved buffered bytes live until the store call completes.
    drop(text_guards);
    response
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PasteSort {
    Size,
    Created,
    Expires,
}

impl PasteSort {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "size" => Some(Self::Size),
            "created" => Some(Self::Created),
            "expires" => Some(Self::Expires),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Size => "size",
            Self::Created => "created",
            Self::Expires => "expires",
        }
    }

    fn default_order(self) -> SortOrder {
        match self {
            Self::Expires => SortOrder::Asc,
            Self::Size | Self::Created => SortOrder::Desc,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SortOrder {
    Asc,
    Desc,
}

impl SortOrder {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "asc" => Some(Self::Asc),
            "desc" => Some(Self::Desc),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
        }
    }

    fn toggle(self) -> Self {
        match self {
            Self::Asc => Self::Desc,
            Self::Desc => Self::Asc,
        }
    }
}

fn parse_sort_order(query: &HashMap<String, String>) -> Result<(PasteSort, SortOrder), String> {
    let sort = match query.get("sort").map(String::as_str) {
        None => PasteSort::Created,
        Some(value) => PasteSort::parse(value)
            .ok_or_else(|| "invalid sort: expected size, created, or expires".to_string())?,
    };
    let order = match query.get("order").map(String::as_str) {
        None => sort.default_order(),
        Some(value) => SortOrder::parse(value)
            .ok_or_else(|| "invalid order: expected asc or desc".to_string())?,
    };
    Ok((sort, order))
}

/// Compare two timestamps with a direction. A missing value sorts last in
/// both directions.
fn compare_optional<T: Ord>(a: Option<T>, b: Option<T>, order: SortOrder) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => match order {
            SortOrder::Asc => a.cmp(&b),
            SortOrder::Desc => b.cmp(&a),
        },
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn sort_pastes(items: &mut [PasteSummary], sort: PasteSort, order: SortOrder) {
    items.sort_by(|a, b| {
        let primary = match sort {
            PasteSort::Size => match order {
                SortOrder::Asc => a.size.cmp(&b.size),
                SortOrder::Desc => b.size.cmp(&a.size),
            },
            PasteSort::Created => compare_optional(a.created_at, b.created_at, order),
            PasteSort::Expires => compare_optional(a.expires_at, b.expires_at, order),
        };
        primary.then_with(|| a.id.cmp(&b.id))
    });
}

/// Build one sortable table header. The active column shows its direction.
/// A click toggles the active column and keeps the date filters.
fn sort_header(
    label: &str,
    key: PasteSort,
    sort: PasteSort,
    order: SortOrder,
    filters: &str,
) -> String {
    let active = sort == key;
    let next_order = if active {
        order.toggle()
    } else {
        key.default_order()
    };
    let arrow = if active {
        match order {
            SortOrder::Asc => " ▲",
            SortOrder::Desc => " ▼",
        }
    } else {
        ""
    };
    let mut href = format!(
        "/pastes?sort={}&order={}",
        key.as_str(),
        next_order.as_str()
    );
    if !filters.is_empty() {
        href.push('&');
        href.push_str(filters);
    }
    format!(
        "<a href=\"{}\">{}{}</a>",
        html_escape(&href),
        html_escape(label),
        arrow
    )
}

async fn list_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let store = state.store();
    let footer = Footer::from_config(&store.config);
    if !store.config.list_enabled {
        return (
            StatusCode::FORBIDDEN,
            page(
                &footer,
                "Listing turned off",
                Some("/pastes"),
                true,
                PageKind::Other,
                &format!("<p>{}</p>", html_escape(LISTING_DISABLED_MESSAGE)),
            ),
        )
            .into_response();
    }
    if let Err(error) = check_list_access(&store, &headers) {
        return match error {
            // A configured token already gated this page, and the shared
            // JSON auth error is what every other UI route returns.
            ListAccessError::Unauthorized(response) => response,
            // This case would otherwise have rendered an open, empty list.
            ListAccessError::MissingToken => unauthorized_page(
                &footer,
                "Listing is gated by DAYFLY_LIST_REQUIRES_TOKEN, but no bearer token \
                 is configured. Set DAYFLY_HTTP_BEARER_TOKEN, or turn the setting off.",
            ),
        };
    }
    let (sort, order) = match parse_sort_order(&query) {
        Ok(value) => value,
        Err(message) => return bad_request_page(&footer, &message),
    };
    let date = query.get("date").cloned().unwrap_or_default();
    let start = query.get("start").cloned().unwrap_or_default();
    let end = query.get("end").cloned().unwrap_or_default();
    let q = query.get("q").cloned().unwrap_or_default();
    let tag = query.get("tag").cloned().unwrap_or_default();
    let request = match parse_list_window_request(
        query.get("date").map(String::as_str),
        query.get("start").map(String::as_str),
        query.get("end").map(String::as_str),
    ) {
        Ok(request) => request,
        Err(e) => return error_page(&footer, e),
    };
    // list_window already filters expired objects (HeadObject per key),
    // so this page is consistent with the API's read-time expiry check.
    let (start_value, end_value) = match &request {
        ListWindowRequest::Default => {
            let (start_date, end_date) =
                default_list_window(Utc::now(), store.config.list_default_days);
            (
                start_date.format("%Y-%m-%d").to_string(),
                end_date.format("%Y-%m-%d").to_string(),
            )
        }
        _ => (start.clone(), end.clone()),
    };
    let cursor = match parse_list_cursor(&query) {
        Ok(cursor) => cursor,
        Err(e) => return error_page(&footer, e),
    };
    let page_result = match &request {
        ListWindowRequest::Date(date) => {
            store
                .list_recent_page(Some(date), 1000, cursor.as_ref())
                .await
        }
        ListWindowRequest::Range { start, end } => {
            store
                .list_window_page(Some(start), Some(end), 1000, cursor.as_ref())
                .await
        }
        ListWindowRequest::RangeFrom { start } => {
            store
                .list_window_page(Some(start), None, 1000, cursor.as_ref())
                .await
        }
        ListWindowRequest::RangeTo { end } => {
            store
                .list_window_page(None, Some(end), 1000, cursor.as_ref())
                .await
        }
        ListWindowRequest::Default => {
            store
                .list_window_page(None, None, 1000, cursor.as_ref())
                .await
        }
    };
    let list_page: ListPage = match page_result {
        Ok(page) => page,
        Err(e) => return error_page(&footer, e),
    };
    let truncated = list_page.truncated;
    let next_cursor: Option<ListCursor> = list_page.next;
    let mut items = list_page.items;
    let q_lower = q.trim().to_lowercase();
    let tag_lower = tag.trim().to_lowercase();
    if !q_lower.is_empty() || !tag_lower.is_empty() {
        items.retain(|item| {
            let q_ok = q_lower.is_empty()
                || item.id.to_lowercase().contains(&q_lower)
                || item
                    .words
                    .as_deref()
                    .is_some_and(|words| words.to_lowercase().contains(&q_lower))
                || item
                    .title
                    .as_deref()
                    .is_some_and(|title| title.to_lowercase().contains(&q_lower))
                || item
                    .filename
                    .as_deref()
                    .is_some_and(|filename| filename.to_lowercase().contains(&q_lower));
            let tag_ok =
                tag_lower.is_empty() || item.tags.iter().any(|item_tag| item_tag == &tag_lower);
            q_ok && tag_ok
        });
    }
    sort_pastes(&mut items, sort, order);

    let mut filters = Vec::new();
    if !date.is_empty() {
        filters.push(format!("date={date}"));
    }
    if !start.is_empty() {
        filters.push(format!("start={start}"));
    }
    if !end.is_empty() {
        filters.push(format!("end={end}"));
    }
    if !q.is_empty() {
        filters.push(format!("q={}", utf8_percent_encode(&q, NON_ALPHANUMERIC)));
    }
    if !tag.is_empty() {
        filters.push(format!(
            "tag={}",
            utf8_percent_encode(&tag, NON_ALPHANUMERIC)
        ));
    }
    let filters = filters.join("&");
    let size_header = sort_header("Size", PasteSort::Size, sort, order, &filters);
    let created_header = sort_header("Created", PasteSort::Created, sort, order, &filters);

    let mut next_query = Vec::new();
    if !filters.is_empty() {
        next_query.push(filters.clone());
    }
    next_query.push(format!("sort={}&order={}", sort.as_str(), order.as_str()));
    if let Some(cursor) = &next_cursor {
        next_query.push(format!(
            "after_date={}&after_key={}",
            utf8_percent_encode(&cursor.date, NON_ALPHANUMERIC),
            utf8_percent_encode(&cursor.start_after, NON_ALPHANUMERIC)
        ));
    }
    let pagination = if truncated {
        let link = next_cursor
            .as_ref()
            .map(|_| {
                format!(
                    " <a class=\"button\" href=\"/pastes?{}\">Next page</a>",
                    html_escape(&next_query.join("&"))
                )
            })
            .unwrap_or_default();
        format!("<p class=\"muted pagination\">More pastes exist beyond this page.{link}</p>")
    } else {
        String::new()
    };

    let mut rows = String::new();
    let show_words = store.config.show_words;
    let show_internal_paths = store.config.show_internal_paths;
    let link_header = if show_internal_paths {
        "Link / ID"
    } else {
        "Link"
    };
    let token_note = if store.config.paste_tokens {
        "<p class=\"muted\">Paste tokens are on. The row Delete buttons need a bearer token. \
         Open a paste and enter its token to delete it, append text, or change expiry.</p>"
    } else {
        ""
    };
    for item in &items {
        let id_esc = html_escape(&item.id);
        let link_cell = match (show_words, item.words.as_deref()) {
            (true, Some(words)) => {
                let words_esc = html_escape(words);
                if show_internal_paths {
                    format!(
                        "<a href=\"/view/{words_esc}\" title=\"{words_esc}\">{words_esc}</a><br><span class=\"muted\">{id_esc}</span>"
                    )
                } else {
                    format!("<a href=\"/view/{words_esc}\" title=\"{words_esc}\">{words_esc}</a>")
                }
            }
            _ => format!("<a href=\"/view/{id_esc}\" title=\"{id_esc}\">{id_esc}</a>"),
        };
        let content_type = html_escape(item.content_type.as_deref().unwrap_or("—"));
        let filename = filename_cell(item.filename.as_deref());
        let title_cell = item
            .title
            .as_deref()
            .map(html_escape)
            .unwrap_or_else(|| "—".to_string());
        let (size_value, size_unit) = human_size_parts(item.size);
        rows.push_str(&format!(
            "<tr class=\"paste-row\"><td>{link_cell}</td><td>{title_cell}</td>\
             {filename}<td><span class=\"content-type-cell\" title=\"{content_type}\">{content_type}</span></td>\
             <td class=\"size-cell\"><span class=\"size-number\">{size_value}</span><span class=\"size-unit\">{size_unit}</span></td>\
             <td>{}</td><td>{}</td>\
             <td><form method=\"post\" action=\"/ui/delete\"><input type=\"hidden\" name=\"id\" value=\"{id_esc}\"><button type=\"submit\">Delete</button></form></td></tr>\n",
            fmt_dt(item.created_at),
            days_remaining(item.expires_at),
        ));
    }
    if rows.is_empty() {
        rows.push_str(
            "<tr><td colspan=\"8\" class=\"muted\">No current pastes in this window.</td></tr>\n",
        );
    }
    page(
        &footer,
        "Current pastes",
        Some("/pastes"),
        false,
        PageKind::List,
        &format!(
            r#"<div class="list-panel"><form method="get" action="/pastes"><p><label>Start <input type="date" name="start" value="{}"></label> <label>End <input type="date" name="end" value="{}"></label> <label>Search <input type="search" name="q" value="{}"></label> <label>Tag <input type="text" name="tag" value="{}"></label> <button type="submit">Show range</button> <span class="hint" title="Dates are UTC. With no dates, the page shows the last {default_days} days, ending today in UTC. Set DAYFLY_LIST_DEFAULT_DAYS to change that. A blank start shows pastes up to the end. A blank end shows pastes from the start. Built from a direct bucket scan (ListObjectsV2 for each date prefix, plus HeadObject per paste). No database. Listing is O(n) in objects scanned and gets slower as the bucket grows — that slowdown is the trigger for adding a database later.">i</span></p></form>
{token_note}<div class="table-wrap"><table><colgroup><col class="col-link"><col class="col-title"><col class="col-filename"><col class="col-content-type"><col class="col-size"><col class="col-created"><col class="col-ttl"><col class="col-action"></colgroup><thead><tr><th>{link_header}</th><th>Title</th><th>Filename</th><th>Content-Type</th><th>{size_header}</th><th>{created_header}</th><th class="ttl-header" title="days">TTL</th><th>Action</th></tr></thead><tbody>{}</tbody></table></div>{pagination}</div>"#,
            html_escape(&start_value),
            html_escape(&end_value),
            html_escape(&q),
            html_escape(&tag),
            rows,
            default_days = store.config.list_default_days,
        ),
    )
    .into_response()
}

#[derive(Debug, Deserialize)]
struct DeleteForm {
    id: String,
    paste_token: Option<String>,
}

async fn delete_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<DeleteForm>,
) -> Response {
    let store = state.store();
    if let Err(resp) =
        check_paste_control(&store, &headers, &form.id, form.paste_token.as_deref()).await
    {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let footer = Footer::from_config(&store.config);
    match store.delete(&form.id).await {
        Ok(()) => Redirect::to("/pastes").into_response(),
        Err(e) => error_page(&footer, e),
    }
}

fn metadata_view_target(id: &str, words: Option<&str>, show_words: bool) -> String {
    let name = if show_words { words.unwrap_or(id) } else { id };
    format!("/view/{name}")
}

#[derive(Debug, Deserialize)]
struct AppendForm {
    id: String,
    paste_token: Option<String>,
    text: String,
}

async fn append_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<AppendForm>,
) -> Response {
    let store = state.store();
    if let Err(resp) =
        check_paste_control(&store, &headers, &form.id, form.paste_token.as_deref()).await
    {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let footer = Footer::from_config(&store.config);
    match store.append_text(&form.id, form.text.as_bytes()).await {
        Ok(appended) => {
            let meta = appended.meta;
            let target =
                metadata_view_target(&meta.id, meta.words.as_deref(), store.config.show_words);
            Redirect::to(&target).into_response()
        }
        Err(error) => error_page(&footer, error),
    }
}

#[derive(Debug, Deserialize)]
struct TtlForm {
    id: String,
    paste_token: Option<String>,
    ttl: String,
}

async fn ttl_submit_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<TtlForm>,
) -> Response {
    let store = state.store();
    if let Err(resp) =
        check_paste_control(&store, &headers, &form.id, form.paste_token.as_deref()).await
    {
        return resp;
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let footer = Footer::from_config(&store.config);
    let ttl = match Ttl::parse(&form.ttl) {
        Ok(ttl) => ttl,
        Err(error) => return bad_request_page(&footer, &error.to_string()),
    };
    match store.set_ttl(&form.id, ttl).await {
        Ok(meta) => {
            let target =
                metadata_view_target(&meta.id, meta.words.as_deref(), store.config.show_words);
            Redirect::to(&target).into_response()
        }
        Err(error) => error_page(&footer, error),
    }
}

/// Maximum lines per paste that the diff view compares.
const MAX_DIFF_LINES: usize = 2_000;

/// Maximum bytes that the diff view reads from each paste.
const MAX_DIFF_BYTES: u64 = 1_000_000;

/// One kind of line in a text diff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiffKind {
    Same,
    Add,
    Delete,
}

/// One line in a text diff.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DiffLine {
    kind: DiffKind,
    text: String,
}

fn split_diff_lines(text: &str) -> Vec<&str> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut lines: Vec<&str> = text.split('\n').collect();
    if text.ends_with('\n') {
        lines.pop();
    }
    lines
}

/// Compare two texts line by line with a longest common subsequence table.
fn diff_text_lines(old: &str, new: &str) -> Result<Vec<DiffLine>, String> {
    let a = split_diff_lines(old);
    let b = split_diff_lines(new);
    if a.len() > MAX_DIFF_LINES || b.len() > MAX_DIFF_LINES {
        return Err(format!(
            "diff supports up to {MAX_DIFF_LINES} lines per paste"
        ));
    }
    let n = a.len();
    let m = b.len();
    let width = m + 1;
    let mut lcs = vec![0u32; (n + 1) * width];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            let index = i * width + j;
            lcs[index] = if a[i] == b[j] {
                lcs[(i + 1) * width + (j + 1)] + 1
            } else {
                lcs[(i + 1) * width + j].max(lcs[i * width + (j + 1)])
            };
        }
    }
    let mut out = Vec::with_capacity(n + m);
    let mut i = 0;
    let mut j = 0;
    while i < n && j < m {
        if a[i] == b[j] {
            out.push(DiffLine {
                kind: DiffKind::Same,
                text: a[i].to_string(),
            });
            i += 1;
            j += 1;
        } else if lcs[(i + 1) * width + j] >= lcs[i * width + (j + 1)] {
            out.push(DiffLine {
                kind: DiffKind::Delete,
                text: a[i].to_string(),
            });
            i += 1;
        } else {
            out.push(DiffLine {
                kind: DiffKind::Add,
                text: b[j].to_string(),
            });
            j += 1;
        }
    }
    while i < n {
        out.push(DiffLine {
            kind: DiffKind::Delete,
            text: a[i].to_string(),
        });
        i += 1;
    }
    while j < m {
        out.push(DiffLine {
            kind: DiffKind::Add,
            text: b[j].to_string(),
        });
        j += 1;
    }
    Ok(out)
}

/// Whether the view page can show this type as escaped text.
///
/// Markup source (HTML, SVG, XML) is text. The view escapes it, so the
/// browser never renders it as markup.
fn text_preview_type(main: &str) -> bool {
    main.starts_with("text/")
        || matches!(
            main,
            "application/json"
                | "application/xml"
                | "application/xhtml+xml"
                | "application/javascript"
                | "image/svg+xml"
        )
}

/// Maximum lines that the view page numbers.
const MAX_NUMBERED_LINES: usize = 5_000;

/// Typed display options for one view request.
///
/// A missing parameter uses its default. A valid parameter overrides the
/// default for one response. An unknown parameter is ignored, and an
/// invalid value returns a 400 page.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ViewOptions {
    line_numbers: bool,
    syntax: syntax::Choice,
    wrap: Option<bool>,
    /// The normalized display query for the Copy link and Raw link.
    link_query: String,
}

/// Add one validated display parameter to the link query.
fn push_view_query(query: &mut String, name: &str, value: &str) {
    query.push(if query.is_empty() { '?' } else { '&' });
    query.push_str(name);
    query.push('=');
    query.push_str(&utf8_percent_encode(value, NON_ALPHANUMERIC).to_string());
}

fn parse_view_options(
    query: &HashMap<String, String>,
    default_line_numbers: bool,
) -> Result<ViewOptions, String> {
    let mut link_query = String::new();

    let line_numbers = match query.get("line_numbers") {
        Some(value) => {
            let parsed = parse_bool_flag(value).ok_or_else(|| {
                "invalid line_numbers: expected on, off, 1, 0, true, false, yes, or no".to_string()
            })?;
            push_view_query(
                &mut link_query,
                "line_numbers",
                if parsed { "on" } else { "off" },
            );
            parsed
        }
        None => default_line_numbers,
    };

    let syntax =
        match query.get("syntax").map(|value| value.trim()) {
            None => syntax::Choice::None,
            Some(value) if value.eq_ignore_ascii_case("auto") => {
                push_view_query(&mut link_query, "syntax", "auto");
                syntax::Choice::Auto
            }
            Some(value) if value.eq_ignore_ascii_case("none") => {
                push_view_query(&mut link_query, "syntax", "none");
                syntax::Choice::None
            }
            Some(value) if !value.is_empty() => {
                push_view_query(&mut link_query, "syntax", value);
                syntax::Choice::Language(value.to_string())
            }
            Some(_) => return Err(
                "invalid syntax: expected auto, none, or a language name such as rust, python, \
                 or json"
                    .to_string(),
            ),
        };

    let wrap = match query.get("wrap") {
        Some(value) => {
            let parsed = parse_bool_flag(value).ok_or_else(|| {
                "invalid wrap: expected on, off, 1, 0, true, false, yes, or no".to_string()
            })?;
            push_view_query(&mut link_query, "wrap", if parsed { "on" } else { "off" });
            Some(parsed)
        }
        None => None,
    };

    Ok(ViewOptions {
        line_numbers,
        syntax,
        wrap,
        link_query,
    })
}

/// Add an explicit wrap or nowrap class to the generated `<pre>` tag.
fn pre_with_wrap(pre: String, wrap: Option<bool>) -> String {
    let Some(wrap) = wrap else {
        return pre;
    };
    let class = if wrap { "wrap" } else { "nowrap" };
    if let Some(rest) = pre.strip_prefix("<pre class=\"") {
        if let Some(end) = rest.find('"') {
            let existing = &rest[..end];
            let after = &rest[end + 1..];
            return format!("<pre class=\"{existing} {class}\"{after}");
        }
    } else if let Some(rest) = pre.strip_prefix("<pre>") {
        return format!("<pre class=\"{class}\">{rest}");
    }
    pre
}

/// Render the text preview, optionally with presentation-only line numbers.
///
/// The generated numbers never enter the DOM text: they come from a CSS
/// counter on an empty span. `textContent` therefore equals `text`.
fn text_pre_view(text: &str, line_numbers: bool) -> String {
    if !line_numbers {
        return format!("<pre>{}</pre>", html_escape(text));
    }
    let lines = text.lines().count();
    if lines > MAX_NUMBERED_LINES {
        return format!("<pre>{}</pre>", html_escape(text));
    }
    let mut out = String::from("<pre class=\"numbered\">");
    for line in text.split_inclusive('\n') {
        out.push_str("<span class=\"line\"><span class=\"ln\" aria-hidden=\"true\"></span>");
        out.push_str(&html_escape(line));
        out.push_str("</span>");
    }
    out.push_str("</pre>");
    out
}

async fn view_inner(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
    query: &HashMap<String, String>,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, headers) {
        return resp;
    }
    let footer = Footer::from_config(&store.config);
    let options = match parse_view_options(query, store.config.view_line_numbers) {
        Ok(options) => options,
        Err(message) => return bad_request_page(&footer, &message),
    };
    let meta = match store.head_metadata(id).await {
        Ok(m) => m,
        Err(e) => return error_page(&footer, e),
    };
    if meta.expired {
        return error_page(&footer, StoreError::Expired(meta.id));
    }
    let highlight_syntax = match syntax::resolve(&options.syntax, meta.filename.as_deref()) {
        Ok(syntax) => syntax,
        Err(message) => return bad_request_page(&footer, &message),
    };
    let id_esc = html_escape(&meta.id);
    let main = meta.content_type.split(';').next().unwrap_or("").trim();
    let target_name = if store.config.show_words {
        meta.words.as_deref().unwrap_or(meta.id.as_str())
    } else {
        meta.id.as_str()
    };
    let heading = meta.title.as_deref().unwrap_or(target_name);
    let target_esc = html_escape(target_name);
    let download_name = html_escape(meta.filename.as_deref().unwrap_or(target_name));
    let title_display = meta
        .title
        .as_deref()
        .map(html_escape)
        .unwrap_or_else(|| "—".to_string());
    let tags_display = if meta.tags.is_empty() {
        "—".to_string()
    } else {
        html_escape(&meta.tags.join(", "))
    };
    let token_field = if store.config.paste_tokens {
        "<p><label>Paste token <input type=\"text\" name=\"paste_token\"></label></p>"
    } else {
        ""
    };
    let raw_href = html_escape(&format!("/raw/{target_name}{}", options.link_query));
    let copy_href = html_escape(&format!("/view/{target_name}{}", options.link_query));
    let mut body = format!(
        "<div class=\"view-bar\">\
         <div class=\"view-actions\">\
         <a class=\"button\" href=\"/v1/pastes/{target_esc}\" download=\"{download_name}\">Download</a>\
         <a class=\"button\" href=\"{raw_href}\">Raw</a>\
         <button type=\"button\" class=\"copy-link\" data-copy=\"{copy_href}\" hidden>Copy link</button>\
         </div>\
         <input type=\"checkbox\" id=\"metadata-toggle\" class=\"metadata-toggle\">\
         <label for=\"metadata-toggle\" class=\"metadata-label\">Metadata &amp; actions</label>\
         <div class=\"metadata-panel\">\
         <p>Title: {}</p><p>Tags: {}</p><p>Filename: {}</p><p>Content-Type: {}</p><p>Size: {}</p><p>Created: {}</p><p>Expires: {} ({})</p>\
         <form method=\"post\" action=\"/ui/ttl\"><input type=\"hidden\" name=\"id\" value=\"{id_esc}\">{token_field}\
         <p><label>New TTL <input type=\"text\" name=\"ttl\" value=\"7d\" required></label> \
         <span class=\"hint\" title=\"Use a duration such as 90m, 12h, or 7d. The new expiry starts now.\">i</span></p>\
         <button type=\"submit\">Change expiry</button></form>\
         <form method=\"post\" action=\"/ui/append\"><input type=\"hidden\" name=\"id\" value=\"{id_esc}\">{token_field}\
         <p><label>Append text<br><textarea name=\"text\" id=\"append-text\"></textarea></label></p>\
         <button type=\"submit\">Append text</button></form>\
         <form method=\"post\" action=\"/ui/delete\"><input type=\"hidden\" name=\"id\" value=\"{id_esc}\">{token_field}<button type=\"submit\">Delete this paste</button></form>\
         </div>\
         </div>",
        title_display,
        tags_display,
        html_escape(meta.filename.as_deref().unwrap_or("—")),
        html_escape(&meta.content_type),
        human_size(meta.size),
        fmt_dt(meta.created_at),
        fmt_dt(meta.expires_at),
        days_remaining_label(meta.expires_at),
    );
    if text_preview_type(main) {
        // Text view, capped at 1 MiB so the page stays usable; the API
        // remains the route for full / sliced reads of large pastes.
        let slice = store.fetch_text(&meta.id, 0, Some(1_000_000)).await;
        match slice {
            Ok(s) => {
                let pre = match highlight_syntax {
                    Some(syntax) => syntax::highlight_pre(&s.text, syntax, options.line_numbers)
                        .unwrap_or_else(|| text_pre_view(&s.text, options.line_numbers)),
                    None => text_pre_view(&s.text, options.line_numbers),
                };
                let pre = pre_with_wrap(pre, options.wrap);
                body.push_str(&format!(
                    "<hr>\
                     <div class=\"content-box\"><button type=\"button\" class=\"copy-content\" \
                     aria-label=\"Copy paste content\" hidden>Copy</button>\
                     {pre}</div>"
                ));
                if s.truncated {
                    body.push_str("<p class=\"muted\">Text truncated at 1 MiB for this view. The raw route returns the full paste.</p>");
                }
            }
            Err(e) => return error_page(&footer, e),
        }
    } else if main.starts_with("image/") && main != "image/svg+xml" {
        // Safe images inline. SVG and HTML are never rendered inline
        // here (see README safety note); they get a download link.
        body.push_str(&format!(
            "<p><img src=\"/v1/pastes/{id_esc}\" alt=\"{}\"></p>",
            html_escape(meta.filename.as_deref().unwrap_or("image"))
        ));
    }
    body.push_str(COPY_LINK_SCRIPT);
    page(&footer, heading, None, true, PageKind::View, &body).into_response()
}

async fn diff_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let store = state.store();
    if let Err(resp) = check_read_auth(&store, &headers) {
        return resp;
    }
    let footer = Footer::from_config(&store.config);
    let Some(a) = query
        .get("a")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    else {
        return bad_request_page(&footer, "provide a and b paste IDs");
    };
    let Some(b) = query
        .get("b")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    else {
        return bad_request_page(&footer, "provide a and b paste IDs");
    };
    let first = match store.head_metadata(a).await {
        Ok(meta) => meta,
        Err(error) => return error_page(&footer, error),
    };
    let second = match store.head_metadata(b).await {
        Ok(meta) => meta,
        Err(error) => return error_page(&footer, error),
    };
    if first.expired {
        return error_page(&footer, StoreError::Expired(first.id));
    }
    if second.expired {
        return error_page(&footer, StoreError::Expired(second.id));
    }
    let first_main = first.content_type.split(';').next().unwrap_or("").trim();
    let second_main = second.content_type.split(';').next().unwrap_or("").trim();
    if !text_preview_type(first_main) || !text_preview_type(second_main) {
        return bad_request_page(&footer, "diff supports only text pastes");
    }
    let first_slice = match store.fetch_text(&first.id, 0, Some(MAX_DIFF_BYTES)).await {
        Ok(slice) => slice,
        Err(error) => return error_page(&footer, error),
    };
    let second_slice = match store.fetch_text(&second.id, 0, Some(MAX_DIFF_BYTES)).await {
        Ok(slice) => slice,
        Err(error) => return error_page(&footer, error),
    };
    let diff = match diff_text_lines(&first_slice.text, &second_slice.text) {
        Ok(diff) => diff,
        Err(message) => return bad_request_page(&footer, &message),
    };
    let added = diff
        .iter()
        .filter(|line| line.kind == DiffKind::Add)
        .count();
    let removed = diff
        .iter()
        .filter(|line| line.kind == DiffKind::Delete)
        .count();
    let first_name = first.words.as_deref().unwrap_or(&first.id);
    let second_name = second.words.as_deref().unwrap_or(&second.id);
    let mut body = format!(
        "<p><a href=\"/view/{}\">{}</a> vs <a href=\"/view/{}\">{}</a></p>\
         <p class=\"diff-summary\">{added} added, {removed} removed</p>",
        html_escape(&first.id),
        html_escape(first_name),
        html_escape(&second.id),
        html_escape(second_name),
    );
    if first_slice.truncated || second_slice.truncated {
        body.push_str("<p class=\"muted\">Text truncated at 1 MiB for this diff.</p>");
    }
    body.push_str("<pre class=\"diff\">");
    for line in &diff {
        let (class, marker) = match line.kind {
            DiffKind::Same => ("diff-same", "  "),
            DiffKind::Add => ("diff-add", "+ "),
            DiffKind::Delete => ("diff-delete", "- "),
        };
        body.push_str(&format!(
            "<span class=\"diff-line {class}\">{}{}</span>",
            marker,
            html_escape(&line.text)
        ));
    }
    body.push_str("</pre>");
    page(&footer, "Diff", None, true, PageKind::Other, &body).into_response()
}

async fn favicon_handler(State(state): State<AppState>) -> Response {
    let store = state.store();
    let Some(favicon) = &store.config.favicon else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(favicon.content_type));
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    (headers, favicon.bytes.to_vec()).into_response()
}

async fn view_dated(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((date, random)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    view_inner(&state, &headers, &format!("{date}/{random}"), &query).await
}

async fn view_bare(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(random): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    view_inner(&state, &headers, &random, &query).await
}

/// Deny framing and block MIME sniffing for every UI response.
///
/// The human pages carry an inline style and script, so a broad
/// `default-src` policy would break them. Keep the policy to framing.
fn apply_ui_security_headers(response: &mut Response) {
    response.headers_mut().insert(
        HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static("frame-ancestors 'none'"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-frame-options"),
        HeaderValue::from_static("DENY"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
}

async fn deny_framing(response: Response) -> Response {
    let mut response = response;
    apply_ui_security_headers(&mut response);
    response
}

/// UI routes for the shared reloadable [`AppState`].
///
/// `main` merges these with the API routes and attaches the same state.
pub fn ui_router(state: AppState) -> Router<AppState> {
    // See http.rs: the store caps streams while it reads them. The 2 MiB
    // axum default would reject real file uploads early. The combined form
    // buffers only small metadata fields, so it disables the coarse limit
    // and relies on the field and stream caps.
    let form_routes = Router::new()
        .route("/ui/upload", post(upload_submit_handler))
        .route("/ui/create", post(create_submit_handler))
        .layer(DefaultBodyLimit::disable());
    // The URL-encoded text form is buffered. Set its body limit from the
    // current text cap for each request, so a reload applies without a
    // router rebuild. The decoded text still goes through the exact cap.
    let text_routes = Router::new()
        .route("/ui/text", post(text_submit_handler))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            text_body_limit,
        ));
    let control_routes = Router::new()
        .route("/ui/delete", post(delete_submit_handler))
        .route("/ui/ttl", post(ttl_submit_handler))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ui_form_guard,
        ));
    let append_routes = Router::new()
        .route("/ui/append", post(append_submit_handler))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            append_body_limit,
        ));
    Router::new()
        .merge(form_routes)
        .merge(text_routes)
        .merge(control_routes)
        .merge(append_routes)
        .route("/", get(index_handler))
        .route("/favicon.ico", get(favicon_handler))
        .route("/pastes", get(list_handler))
        .route("/view/{date}/{random}", get(view_dated))
        .route("/view/{random}", get(view_bare))
        .route("/diff", get(diff_handler))
        .layer(map_response(deny_framing))
}

/// Check bearer auth and origin before a URL-encoded form parses its body.
async fn ui_form_guard(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let store = state.store();
    let headers = request.headers().clone();
    if !store.config.paste_tokens {
        if let Err(resp) = check_auth(&store, &headers) {
            return resp;
        }
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    next.run(request).await
}

/// Enforce the current text cap on the URL-encoded form body and charge
/// the bytes actually read to the in-flight buffered-byte budget.
///
/// The body is checked for auth and origin first, then read with the
/// configured body-read timeout. The limit follows the current
/// configuration, so a reload affects the next request.
async fn text_body_limit(State(state): State<AppState>, request: Request, next: Next) -> Response {
    read_text_form(state, request, next, false).await
}

async fn append_body_limit(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    read_text_form(state, request, next, true).await
}

async fn read_text_form(
    state: AppState,
    mut request: Request,
    next: Next,
    paste_token_auth: bool,
) -> Response {
    let store = state.store();
    let headers = request.headers().clone();
    if !(paste_token_auth && store.config.paste_tokens) {
        if let Err(resp) = check_auth(&store, &headers) {
            return resp;
        }
    }
    if !same_origin_allowed(&headers) {
        return forbidden_page();
    }
    let limit = text_form_body_limit(store.config.max_text_paste_bytes());
    DefaultBodyLimit::max(limit).apply(&mut request);
    let timeout_seconds = store.config.http_body_read_timeout_seconds;
    let (parts, body) = request.into_parts();
    let mut stream = body.into_data_stream();
    let mut bytes = Vec::new();
    let mut guards = Vec::new();
    let footer = Footer::from_config(&store.config);
    loop {
        let next_chunk = if timeout_seconds == 0 {
            stream.next().await
        } else {
            match tokio::time::timeout(Duration::from_secs(timeout_seconds), stream.next()).await {
                Ok(chunk) => chunk,
                Err(_) => {
                    return error_page(
                        &footer,
                        StoreError::RequestTimeout("request body read timed out".to_string()),
                    );
                }
            }
        };
        let Some(chunk) = next_chunk else {
            break;
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(_) => return error_page(&footer, StoreError::RequestBody),
        };
        if bytes.len().saturating_add(chunk.len()) > limit {
            return error_page(
                &footer,
                StoreError::TooLarge {
                    limit: store.config.max_text_paste_bytes(),
                },
            );
        }
        let Some(guard) = state.reserve_buffered(chunk.len() as u64) else {
            return crate::http::buffered_limit_response();
        };
        guards.push(guard);
        bytes.extend_from_slice(&chunk);
    }
    let request = Request::from_parts(parts, Body::from(bytes));
    let response = next.run(request).await;
    drop(guards);
    response
}

/// Raw-body limit for the URL-encoded text form.
///
/// The worst case is three bytes on the wire for every decoded byte.
/// The extra margin covers the form field names, the filename, and the
/// TTL. The decoded text is still capped exactly by
/// `max_text_paste_bytes`.
fn text_form_body_limit(max_text_paste_bytes: u64) -> usize {
    let encoded = max_text_paste_bytes.saturating_mul(3);
    usize::try_from(encoded.saturating_add(8 * 1024)).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::header::{CONTENT_TYPE, HOST, ORIGIN, REFERER};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;
    use crate::config::Config;
    use crate::store::Store;

    const TEST_TOKEN: &str = "correct-horse-battery-staple";

    fn test_config() -> Config {
        Config {
            endpoint: "http://127.0.0.1:1".to_string(),
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            s3_force_path_style: true,
            access_key_id: "test-access-key".to_string(),
            secret_access_key: "test-secret-key".to_string(),
            max_text_bytes: 10 * 1024 * 1024,
            max_file_bytes: 1024 * 1024 * 1024,
            max_paste_bytes: 1024 * 1024 * 1024,
            multipart_abort_after_seconds: 3_600,
            cleanup_interval_seconds: 0,
            cleanup_on_startup: false,
            search_max_bytes: 64 * 1024 * 1024,
            search_prefix_max_bytes: 64 * 1024 * 1024,
            alias_words: 3,
            default_ttl_days: 7,
            min_ttl_days: 0,
            max_ttl_days: 3650,
            ttl_choices: vec![1, 3, 7, 14, 30, 90],
            list_default_days: 2,
            retention_by_size: false,
            retention_min_days: 30,
            retention_max_days: 365,
            http_bind: "127.0.0.1:0".to_string(),
            log_format: crate::config::LogFormat::Text,
            log_raw_paste_ids: false,
            metrics_bind: None,
            metrics_allowed_networks: Vec::new(),
            trusted_proxies: Vec::new(),
            public_base_url: None,
            show_words: false,
            show_internal_paths: false,
            inline_pdf: true,
            view_line_numbers: false,
            allow_unauthenticated: false,
            write_requires_token: false,
            list_requires_token: false,
            list_enabled: true,
            paste_tokens: false,
            expose_creator_addr: false,
            rate_limit_per_minute: 0,
            http_request_timeout_seconds: 600,
            http_body_read_timeout_seconds: 120,
            http_body_write_timeout_seconds: 120,
            http_max_in_flight: 256,
            http_max_uploads: 32,
            http_max_search_list: 32,
            http_max_buffered_bytes: 0,
            s3_connect_timeout_seconds: 5,
            s3_read_timeout_seconds: 30,
            s3_operation_timeout_seconds: 120,
            http_bearer_token: None,
            mcp_local_root: None,
            favicon: None,
            robots_txt: None,
            security_txt: None,
            site_name: None,
            contact: None,
            aup_url: None,
        }
    }

    async fn test_state(token: Option<&str>) -> AppState {
        let mut config = test_config();
        config.http_bearer_token = token.map(str::to_string);
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    async fn ui_list_body(state: AppState, auth: Option<&str>) -> (StatusCode, String) {
        let app = ui_router(state.clone()).with_state(state);
        let mut builder = Request::builder().method("GET").uri("/pastes");
        if let Some(auth) = auth {
            builder = builder.header(axum::http::header::AUTHORIZATION, auth);
        }
        let request = builder.body(Body::empty()).expect("request must build");
        let response = app
            .oneshot(request)
            .await
            .expect("router call must complete");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("response body must be readable");
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    /// Call the UI list route. A passing token reaches the unreachable test
    /// S3 endpoint, and the UI maps that S3 error to a 5xx status. A 401
    /// means the auth check rejected the request.
    async fn ui_list_status(state: AppState, auth: Option<&str>) -> StatusCode {
        ui_list_body(state, auth).await.0
    }

    #[tokio::test]
    async fn ui_wrong_bearer_token_returns_401() {
        let state = test_state(Some(TEST_TOKEN)).await;
        assert_eq!(
            ui_list_status(state, Some("Bearer wrong-horse-battery-staple")).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn ui_right_bearer_token_passes_auth_and_reaches_the_store() {
        let state = test_state(Some(TEST_TOKEN)).await;
        let auth = format!("Bearer {TEST_TOKEN}");
        assert_eq!(
            ui_list_status(state, Some(&auth)).await,
            StatusCode::BAD_GATEWAY,
            "the right token must pass auth and reach the S3 sink"
        );
    }

    #[tokio::test]
    async fn ui_without_configured_token_passes_auth_and_reaches_the_store() {
        let state = test_state(None).await;
        assert_eq!(
            ui_list_status(state, None).await,
            StatusCode::BAD_GATEWAY,
            "an unset token must leave the UI routes open"
        );
    }

    async fn state_with_gated_listing(token: Option<&str>) -> AppState {
        let mut config = test_config();
        config.list_requires_token = true;
        config.http_bearer_token = token.map(str::to_string);
        AppState::new(
            Store::from_config(config)
                .await
                .expect("test S3 config must build without network access"),
        )
    }

    #[tokio::test]
    async fn ui_gated_listing_without_a_configured_token_renders_401() {
        let state = state_with_gated_listing(None).await;
        let (status, body) = ui_list_body(state, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(
            body.contains("DAYFLY_LIST_REQUIRES_TOKEN"),
            "the page must name the setting: {body}"
        );
        assert!(
            body.contains("DAYFLY_HTTP_BEARER_TOKEN"),
            "the page must name the missing token: {body}"
        );
        assert!(
            !body.contains("No current pastes"),
            "a refusal must not look like an empty list: {body}"
        );
    }

    #[tokio::test]
    async fn ui_gated_listing_requires_the_token() {
        let state = state_with_gated_listing(Some(TEST_TOKEN)).await;
        assert_eq!(ui_list_status(state, None).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn ui_gated_listing_accepts_the_token() {
        let state = state_with_gated_listing(Some(TEST_TOKEN)).await;
        let auth = format!("Bearer {TEST_TOKEN}");
        assert_eq!(
            ui_list_status(state, Some(&auth)).await,
            StatusCode::BAD_GATEWAY,
            "the right token must pass the list gate and reach the S3 sink"
        );
    }

    #[tokio::test]
    async fn ui_html_responses_deny_framing() {
        let state = test_state(None).await;
        let app = ui_router(state.clone()).with_state(state);

        for uri in ["/", "/pastes", "/view/example"] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(uri)
                        .body(Body::empty())
                        .expect("request must build"),
                )
                .await
                .expect("router call must complete");
            assert_eq!(
                response
                    .headers()
                    .get("content-security-policy")
                    .and_then(|value| value.to_str().ok()),
                Some("frame-ancestors 'none'"),
                "{uri}"
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-frame-options")
                    .and_then(|value| value.to_str().ok()),
                Some("DENY"),
                "{uri}"
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-content-type-options")
                    .and_then(|value| value.to_str().ok()),
                Some("nosniff"),
                "{uri}"
            );
        }
    }

    /// The create page must show a loading indicator for a file upload.
    ///
    /// The page serves the indicator hidden. The submit script shows it
    /// and disables the submit button when a file upload starts.
    #[tokio::test]
    async fn ui_create_page_shows_upload_loading_indicator() {
        let state = test_state(None).await;
        let app = ui_router(state.clone()).with_state(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/")
                    .body(Body::empty())
                    .expect("request must build"),
            )
            .await
            .expect("router call must complete");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("response body must be readable");
        let body = String::from_utf8_lossy(&body).into_owned();
        assert!(
            body.contains("id=\"upload-loading\""),
            "the page must render the loading element"
        );
        assert!(
            body.contains("id=\"upload-loading-text\""),
            "the page must render the loading text element"
        );
        assert!(
            body.contains("class=\"spinner\""),
            "the page must render the spinner graphic"
        );
        assert!(
            body.contains("id=\"create-submit\""),
            "the submit button must have an id for the script"
        );
        assert!(
            body.contains("loading.hidden = false"),
            "the submit script must show the loading element"
        );
        assert!(
            body.contains("submit.disabled = true"),
            "the submit script must disable the submit button"
        );
    }

    fn summary(
        id: &str,
        size: u64,
        created_at: Option<DateTime<Utc>>,
        expires_at: Option<DateTime<Utc>>,
    ) -> PasteSummary {
        PasteSummary {
            id: id.to_string(),
            key: format!("pastes/{id}"),
            words: None,
            title: None,
            tags: Vec::new(),
            size,
            last_modified: created_at,
            expires_at,
            created_at,
            content_type: Some("text/plain".to_string()),
            filename: None,
        }
    }

    fn dt(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .expect("test timestamp must parse")
            .with_timezone(&Utc)
    }

    #[test]
    fn sort_pastes_covers_size_created_and_expires() {
        let early = dt("2026-10-01T00:00:00Z");
        let late = dt("2026-10-02T00:00:00Z");
        let soon = dt("2026-10-10T00:00:00Z");
        let later = dt("2026-10-20T00:00:00Z");
        let mut items = vec![
            summary("2026-10-28/a", 20, Some(late), Some(later)),
            summary("2026-10-28/b", 10, Some(early), None),
            summary("2026-10-28/c", 30, None, Some(soon)),
        ];

        sort_pastes(&mut items, PasteSort::Size, SortOrder::Desc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/c", "2026-10-28/a", "2026-10-28/b"]
        );
        sort_pastes(&mut items, PasteSort::Size, SortOrder::Asc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/b", "2026-10-28/a", "2026-10-28/c"]
        );

        sort_pastes(&mut items, PasteSort::Created, SortOrder::Desc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/a", "2026-10-28/b", "2026-10-28/c"]
        );
        sort_pastes(&mut items, PasteSort::Created, SortOrder::Asc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/b", "2026-10-28/a", "2026-10-28/c"]
        );

        sort_pastes(&mut items, PasteSort::Expires, SortOrder::Asc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/c", "2026-10-28/a", "2026-10-28/b"]
        );
        sort_pastes(&mut items, PasteSort::Expires, SortOrder::Desc);
        assert_eq!(
            items
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            ["2026-10-28/a", "2026-10-28/c", "2026-10-28/b"]
        );
    }

    #[test]
    fn sort_defaults_to_created_descending_and_rejects_bad_values() {
        let empty = HashMap::new();
        assert_eq!(
            parse_sort_order(&empty).expect("defaults must parse"),
            (PasteSort::Created, SortOrder::Desc)
        );

        let mut size = HashMap::new();
        size.insert("sort".to_string(), "size".to_string());
        assert_eq!(
            parse_sort_order(&size).expect("size must parse"),
            (PasteSort::Size, SortOrder::Desc)
        );

        let mut expires = HashMap::new();
        expires.insert("sort".to_string(), "expires".to_string());
        assert_eq!(
            parse_sort_order(&expires).expect("expires must parse"),
            (PasteSort::Expires, SortOrder::Asc)
        );

        let mut bad_sort = HashMap::new();
        bad_sort.insert("sort".to_string(), "bogus".to_string());
        assert!(parse_sort_order(&bad_sort).is_err());

        let mut bad_order = HashMap::new();
        bad_order.insert("order".to_string(), "sideways".to_string());
        assert!(parse_sort_order(&bad_order).is_err());
    }

    #[test]
    fn sort_headers_toggle_and_keep_filters() {
        let filters = "date=2026-10-28&start=2026-10-01&end=2026-10-31";
        let created = sort_header(
            "Created",
            PasteSort::Created,
            PasteSort::Created,
            SortOrder::Desc,
            filters,
        );
        assert!(
            created.contains(
                "href=\"/pastes?sort=created&amp;order=asc&amp;date=2026-10-28&amp;start=2026-10-01&amp;end=2026-10-31\""
            ),
            "got: {created}"
        );
        assert!(created.contains("Created ▼"), "got: {created}");

        let size = sort_header(
            "Size",
            PasteSort::Size,
            PasteSort::Created,
            SortOrder::Desc,
            filters,
        );
        assert!(
            size.contains(
                "href=\"/pastes?sort=size&amp;order=desc&amp;date=2026-10-28&amp;start=2026-10-01&amp;end=2026-10-31\""
            ),
            "got: {size}"
        );
        assert!(
            !size.contains('▼'),
            "inactive header must have no arrow: {size}"
        );
    }

    #[tokio::test]
    async fn list_rejects_invalid_sort_and_order() {
        let state = test_state(None).await;
        let app = ui_router(state.clone()).with_state(state);
        for uri in ["/pastes?sort=bogus", "/pastes?order=sideways"] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(uri)
                        .body(Body::empty())
                        .expect("request must build"),
                )
                .await
                .expect("router call must complete");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        }
    }

    #[test]
    fn error_page_uses_the_shared_status_mapping() {
        assert_eq!(
            error_page(&Footer::default(), StoreError::Io("disk".to_string())).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            error_page(&Footer::default(), StoreError::S3("s3".to_string())).status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            error_page(&Footer::default(), StoreError::QuotaExceeded).status(),
            StatusCode::INSUFFICIENT_STORAGE
        );
    }

    /// Read a response body as text.
    async fn response_body(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body must read");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    #[tokio::test]
    async fn page_escapes_the_title() {
        let response = page(
            &Footer::default(),
            "<script>alert(1)</script>",
            None,
            true,
            PageKind::Other,
            "",
        );
        let rendered = response_body(response).await;
        assert!(
            rendered.contains("<title>&lt;script&gt;alert(1)&lt;/script&gt; — dayfly</title>"),
            "the title tag must be escaped: {rendered}"
        );
        assert!(
            rendered.contains("<h1>&lt;script&gt;alert(1)&lt;/script&gt;</h1>"),
            "the heading must be escaped: {rendered}"
        );
        assert!(!rendered.contains("<script>alert(1)</script>"));
    }

    #[tokio::test]
    async fn page_carries_no_store() {
        let response = page(&Footer::default(), "Home", None, true, PageKind::Other, "");
        assert_eq!(
            response.headers()[CACHE_CONTROL],
            "private, no-store",
            "a dynamic page must not be cached"
        );
        let rendered = response_body(response).await;
        assert!(
            rendered.contains("<footer>dayfly — internal use only · &copy; 2026 suorcd</footer>"),
            "the default footer must keep the internal-use text: {rendered}"
        );
    }

    #[tokio::test]
    async fn footer_defaults_to_internal_use() {
        let response = page(&Footer::default(), "Home", None, true, PageKind::Other, "");
        let rendered = response_body(response).await;
        assert!(
            rendered.contains("<footer>dayfly — internal use only · &copy; 2026 suorcd</footer>"),
            "the default footer must keep the internal-use text: {rendered}"
        );
    }

    #[test]
    fn footer_site_name_replaces_internal_use() {
        let footer = Footer {
            site_name: Some("dayfly".to_string()),
            ..Footer::default()
        };
        assert_eq!(footer.render(), "dayfly · &copy; 2026 suorcd");
    }

    #[test]
    fn footer_links_contact_and_acceptable_use() {
        let footer = Footer {
            site_name: Some("pastes.example".to_string()),
            contact: Some("abuse@example.com".to_string()),
            aup_url: Some("https://example.com/aup".to_string()),
        };
        assert_eq!(
            footer.render(),
            "pastes.example · <a href=\"mailto:abuse@example.com\">abuse@example.com</a> · \
             <a href=\"https://example.com/aup\">acceptable use</a> · &copy; 2026 suorcd"
        );
    }

    #[test]
    fn footer_escapes_configured_values() {
        let footer = Footer {
            site_name: Some("<script>alert(1)</script>".to_string()),
            contact: Some("\"><script>alert(2)</script>".to_string()),
            aup_url: Some("https://example.com/\"x".to_string()),
        };
        let rendered = footer.render();
        assert!(!rendered.contains("<script>"));
        assert!(rendered.contains("&lt;script&gt;"));
    }

    #[test]
    fn text_pre_view_preserves_cr_bytes_and_accepts_the_line_limit() {
        let rendered = text_pre_view("a\r\nb\r\n", false);
        assert!(
            !rendered.contains('\r'),
            "a raw CR would be normalized by the HTML parser: {rendered:?}"
        );
        assert!(rendered.contains("a&#13;\nb&#13;"), "got {rendered:?}");

        let at_limit = "x\n".repeat(MAX_NUMBERED_LINES);
        let numbered = text_pre_view(&at_limit, true);
        assert!(numbered.contains("<pre class=\"numbered\">"));
        assert_eq!(
            numbered.matches("<span class=\"line\">").count(),
            MAX_NUMBERED_LINES
        );
        let over_limit = "x\n".repeat(MAX_NUMBERED_LINES + 1);
        assert!(!text_pre_view(&over_limit, true).contains("class=\"numbered\""));
    }

    #[test]
    fn html_escape_covers_script() {
        assert_eq!(
            html_escape("<script>alert(\"x\")</script>"),
            "&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;"
        );
    }

    #[test]
    fn middle_truncate_filename_keeps_the_extension() {
        assert_eq!(middle_truncate_filename("short.txt"), "short.txt");
        assert_eq!(
            middle_truncate_filename("a2345678901234567890123456"),
            "a23456789012345…7890123456"
        );
        assert_eq!(
            middle_truncate_filename("very-long-report-name-that-keeps-going.xlsx"),
            "very-long-repor…going.xlsx"
        );
    }

    #[test]
    fn human_size_units() {
        assert_eq!(human_size(0), "0 B");
        assert_eq!(human_size(512), "512 B");
        assert_eq!(human_size(2048), "2 KiB");
        assert_eq!(human_size(5 * 1024 * 1024), "5 MiB");
        assert_eq!(human_size(1024 * 1024 - 1), "1 MiB");
        assert_eq!(human_size_parts(1536), (2, "KiB"));
    }

    #[test]
    fn days_remaining_expired_and_future() {
        let past = Utc::now() - chrono::Duration::days(1);
        assert_eq!(days_remaining(Some(past)), "expired");
        let today = Utc::now();
        let future = today + chrono::Duration::days(3);
        assert_eq!(days_remaining(Some(future)), "03");
        assert_eq!(days_remaining_label(Some(future)), "03 days");
        let tomorrow = today + chrono::Duration::hours(1);
        assert_eq!(days_remaining(Some(tomorrow)), "01");
        assert_eq!(days_remaining_label(Some(tomorrow)), "01 day");
        assert_eq!(days_remaining(None), "—");
    }

    fn same_origin(host: &str, origin: Option<&str>, referer: Option<&str>) -> bool {
        let mut headers = HeaderMap::new();
        headers.insert(HOST, host.parse().expect("host header"));
        if let Some(origin) = origin {
            headers.insert(ORIGIN, origin.parse().expect("origin header"));
        }
        if let Some(referer) = referer {
            headers.insert(REFERER, referer.parse().expect("referer header"));
        }
        same_origin_allowed(&headers)
    }

    #[test]
    fn same_origin_origin_is_allowed() {
        assert!(same_origin(
            "dayfly.example",
            Some("https://dayfly.example"),
            None
        ));
    }

    #[test]
    fn cross_site_origin_is_denied() {
        assert!(!same_origin(
            "dayfly.example",
            Some("https://evil.example"),
            None
        ));
    }

    #[test]
    fn same_origin_referer_with_path_is_allowed() {
        assert!(same_origin(
            "dayfly.example:8080",
            None,
            Some("http://dayfly.example:8080/pastes")
        ));
    }

    #[test]
    fn cross_site_referer_is_denied() {
        assert!(!same_origin(
            "dayfly.example",
            None,
            Some("https://evil.example/pastes")
        ));
    }

    #[test]
    fn missing_origin_and_referer_is_denied() {
        assert!(!same_origin("dayfly.example", None, None));
    }

    #[test]
    fn null_origin_is_denied() {
        assert!(!same_origin("dayfly.example", Some("null"), None));
    }

    #[test]
    fn malformed_origin_is_denied() {
        assert!(!same_origin("dayfly.example", Some("https://"), None));
        assert!(!same_origin("dayfly.example", Some("not a url"), None));
    }

    #[test]
    fn malformed_origin_does_not_fall_back_to_referer() {
        assert!(!same_origin(
            "dayfly.example",
            Some("null"),
            Some("https://dayfly.example/pastes")
        ));
    }

    #[test]
    fn host_comparison_ignores_ascii_case() {
        assert!(same_origin(
            "DAYFLY.EXAMPLE",
            Some("https://dayfly.EXAMPLE"),
            None
        ));
    }

    #[test]
    fn default_port_matches_omitted_port() {
        assert!(same_origin(
            "dayfly.example",
            Some("https://dayfly.example:443"),
            None
        ));
    }

    #[tokio::test]
    async fn cross_site_delete_post_is_forbidden() {
        let state = AppState::new(
            Store::from_config(test_config())
                .await
                .expect("test S3 config must build without network access"),
        );
        let app = ui_router(state.clone()).with_state(state);
        let request = Request::builder()
            .method("POST")
            .uri("/ui/delete")
            .header(HOST, "dayfly.example")
            .header(ORIGIN, "https://evil.example")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from("id=2026-10-28/abc123"))
            .expect("request must build");
        let response = app
            .oneshot(request)
            .await
            .expect("router call must complete");
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "a cross-site delete post must be rejected"
        );
    }

    #[test]
    fn line_diff_marks_unchanged_added_and_removed_lines() {
        let diff = diff_text_lines("one\ntwo\nthree\n", "one\nTWO\nthree\nfour\n")
            .expect("the diff must build");
        assert_eq!(
            diff,
            vec![
                DiffLine {
                    kind: DiffKind::Same,
                    text: "one".to_string(),
                },
                DiffLine {
                    kind: DiffKind::Delete,
                    text: "two".to_string(),
                },
                DiffLine {
                    kind: DiffKind::Add,
                    text: "TWO".to_string(),
                },
                DiffLine {
                    kind: DiffKind::Same,
                    text: "three".to_string(),
                },
                DiffLine {
                    kind: DiffKind::Add,
                    text: "four".to_string(),
                },
            ]
        );
    }

    #[test]
    fn line_diff_rejects_text_over_the_line_cap() {
        let large = "x\n".repeat(2001);
        let error = diff_text_lines(&large, "").expect_err("the line cap must reject");
        assert!(error.contains("2000"));
    }

    #[test]
    fn view_options_default_to_the_configured_line_numbers() {
        let query = HashMap::new();
        let options = parse_view_options(&query, true).expect("defaults must parse");
        assert!(options.line_numbers);
        assert_eq!(options.syntax, crate::syntax::Choice::None);
        assert_eq!(options.link_query, "");

        let mut query = HashMap::new();
        query.insert("line_numbers".to_string(), "0".to_string());
        let options = parse_view_options(&query, true).expect("the override must parse");
        assert!(!options.line_numbers);
        assert_eq!(options.link_query, "?line_numbers=off");
    }

    #[test]
    fn view_options_parse_and_normalize_syntax() {
        let mut query = HashMap::new();
        query.insert("syntax".to_string(), "Rust".to_string());
        let options = parse_view_options(&query, false).expect("Rust must parse");
        assert_eq!(
            options.syntax,
            crate::syntax::Choice::Language("Rust".to_string())
        );
        assert_eq!(options.link_query, "?syntax=Rust");

        query.insert("syntax".to_string(), "auto".to_string());
        let options = parse_view_options(&query, false).expect("auto must parse");
        assert_eq!(options.syntax, crate::syntax::Choice::Auto);
        assert_eq!(options.link_query, "?syntax=auto");

        query.insert("syntax".to_string(), "none".to_string());
        let options = parse_view_options(&query, false).expect("none must parse");
        assert_eq!(options.syntax, crate::syntax::Choice::None);
        assert_eq!(options.link_query, "?syntax=none");
    }

    #[test]
    fn view_options_reject_invalid_values_and_ignore_unknown_ones() {
        let mut query = HashMap::new();
        query.insert("line_numbers".to_string(), "maybe".to_string());
        let error = parse_view_options(&query, false).expect_err("a bad boolean must fail");
        assert!(error.contains("line_numbers"));
        assert!(error.contains("expected"));

        let mut query = HashMap::new();
        query.insert("syntax".to_string(), "  ".to_string());
        let error = parse_view_options(&query, false).expect_err("an empty syntax must fail");
        assert!(error.contains("syntax"));

        let mut query = HashMap::new();
        query.insert("unused".to_string(), "value".to_string());
        let options = parse_view_options(&query, false).expect("unknown parameters must pass");
        assert_eq!(options.link_query, "");
    }

    #[test]
    fn view_options_keep_both_parameters_in_the_links() {
        let mut query = HashMap::new();
        query.insert("line_numbers".to_string(), "yes".to_string());
        query.insert("syntax".to_string(), "rust".to_string());
        let options = parse_view_options(&query, false).expect("the options must parse");
        assert_eq!(options.link_query, "?line_numbers=on&syntax=rust");
    }

    #[test]
    fn view_options_parse_and_normalize_wrap() {
        let mut query = HashMap::new();
        let options = parse_view_options(&query, false).expect("defaults must parse");
        assert_eq!(options.wrap, None);
        assert_eq!(options.link_query, "");

        query.insert("wrap".to_string(), "1".to_string());
        let options = parse_view_options(&query, false).expect("wrap=1 must parse");
        assert_eq!(options.wrap, Some(true));
        assert_eq!(options.link_query, "?wrap=on");

        query.insert("wrap".to_string(), "no".to_string());
        let options = parse_view_options(&query, false).expect("wrap=no must parse");
        assert_eq!(options.wrap, Some(false));
        assert_eq!(options.link_query, "?wrap=off");

        query.insert("wrap".to_string(), "maybe".to_string());
        let error = parse_view_options(&query, false).expect_err("a bad wrap must fail");
        assert!(error.contains("wrap"));
        assert!(error.contains("expected"));
    }
}
