'use strict';
// The category list of a country: the list in its data file, plus every category the
// medicines actually use (CZ, SK, HR, SI, HU, RO, GR and LU have no list at all, and
// e.g. "Oncology" is used in BE but missing from its list, so the form could not show
// it), plus "Other" for medicines without a usable ATC code.
const OTHER = 'Other';

function resolveCategories(fileCategories, medicines) {
  const names = [];
  const add = n => { if (n && !names.includes(n)) names.push(n); };
  for (const c of Array.isArray(fileCategories) ? fileCategories : []) add(c && typeof c === 'object' ? c.name : c);
  const used = {};
  for (const m of medicines || []) if (m && m.category) used[m.category] = (used[m.category] || 0) + 1;
  Object.keys(used).filter(n => n !== OTHER).sort((a, b) => used[b] - used[a] || a.localeCompare(b)).forEach(add);
  add(OTHER);
  return names.map(name => ({ name }));
}

module.exports = { resolveCategories, OTHER };
