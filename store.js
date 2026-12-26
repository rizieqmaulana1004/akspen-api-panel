'use strict';

// Loader dataset hasil ingest (data-store/*.ndjson + manifest.json).
// File ditulis ingest.mjs; folder data-store TIDAK masuk git
// (panel narik sumber sendiri, update tanpa upload zip).
// Tiap baris NDJSON = satu entri bentuk sama data.js:
// {type, term, meaning, example, detail, source_id, source, license}

const fs = require('node:fs');
const path = require('node:path');

const STORE_DIR = process.env.DATA_STORE_DIR ||
  path.join(__dirname, 'data-store');

function loadStore() {
  const entries = [];
  let manifest = null;
  try {
    manifest = JSON.parse(
      fs.readFileSync(path.join(STORE_DIR, 'manifest.json'), 'utf8'));
  } catch { /* belum pernah ingest */ }
  let files = [];
  try {
    files = fs.readdirSync(STORE_DIR)
      .filter((f) => f.endsWith('.ndjson')).sort();
  } catch { return { entries, manifest }; }
  for (const file of files) {
    const text = fs.readFileSync(path.join(STORE_DIR, file), 'utf8');
    for (const line of text.split('\n')) {
      if (!line.trim()) continue;
      try {
        const e = JSON.parse(line);
        if (e && e.type && e.term) entries.push(e);
      } catch { /* baris rusak dilewati */ }
    }
  }
  return { entries, manifest };
}

module.exports = { loadStore, STORE_DIR };
