'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { resolveCategories } = require('../lib/categories');

test('resolveCategories: file list first, then used categories, then Other', () => {
  const r = resolveCategories([{ name: 'A' }, 'B'], [{ category: 'C' }, { category: 'C' }, { category: 'D' }, { category: 'A' }]);
  assert.deepStrictEqual(r.map(c => c.name), ['A', 'B', 'C', 'D', 'Other']);
});

test('resolveCategories: works without a file list', () => {
  assert.deepStrictEqual(resolveCategories(undefined, [{ category: 'X' }]).map(c => c.name), ['X', 'Other']);
  assert.deepStrictEqual(resolveCategories(null, []).map(c => c.name), ['Other']);
});

// Regression: CZ, SK, HR, SI, HU, RO, GR and LU had no category list (the server crashed on
// start), and BE used "Oncology" without listing it (the form could not show the category).
test('every country file resolves to a list that covers all its medicines', () => {
  const dir = path.join(__dirname, '..', 'data', 'countries');
  const files = fs.readdirSync(dir).filter(f => f.endsWith('.js'));
  assert.ok(files.length >= 26);
  for (const f of files) {
    const mod = require(path.join(dir, f));
    const names = new Set(resolveCategories(mod.CATEGORIES, mod.MEDICINES).map(c => c.name));
    assert.ok(names.has('Other'), `${f}: Other missing`);
    for (const m of mod.MEDICINES) assert.ok(names.has(m.category), `${f}: "${m.category}" (${m.name}) not in the list`);
  }
});
