'use strict';
const { fault } = require('./purchase-domain.cjs');
const escape = value => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const dash = '[-‐‑‒–—−﹘﹣－]';
function contractPattern(query) {
  // Contract numbers often use a typographic dash or spaces around the separator.
  return query.split(/[-‐‑‒–—−﹘﹣－]/u).map(part => escape(part.trim()).replace(/\s+/g, '\\s*')).join(`\\s*(?:${dash}\\s*)?`);
}
function datePattern(query) {
  if (/^\d{4}(?:-\d{0,2}(?:-\d{0,2})?)?$/.test(query)) return `^${escape(query)}`;
  let match = /^(\d{1,2})\.(\d{1,2})\.(\d{0,4})$/.exec(query);
  if (match) return `^${match[3]}[0-9]{${4 - match[3].length}}-${match[2].padStart(2, '0')}-${match[1].padStart(2, '0')}`;
  match = /^(\d{1,2})\.(\d{4})$/.exec(query);
  if (match) return `^${match[2]}-${match[1].padStart(2, '0')}`;
  match = /^(\d{1,2})\.(\d{0,2})$/.exec(query);
  if (match) {
    const month = match[2] ? match[2].length === 1 ? `(?:0${match[2]}|${match[2]}[0-9])` : match[2] : '[0-9]{2}';
    return `^[0-9]{4}-${month}-${match[1].padStart(2, '0')}`;
  }
  if (/^\d{1,2}$/.test(query)) return `^[0-9]{4}-[0-9]{2}-${escape(query)}`;
  // An incomplete or unsupported date is an empty result, not a transient form error.
  return 'a^';
}
function documentSearch(value, searchBy = 'all') {
  const fields = {
    contractNumber: ['contractNumber'], contractDate: ['contractDate'], documentNumber: ['number', 'incomingNumber'],
    date: ['date', 'incomingDate'], party: ['party'], organization: ['organization'],
    registrationNumber: ['registrationNumber'], comment: ['comment', 'additionalInformation'], all: ['search'],
  };
  if (typeof searchBy !== 'string' || !Object.hasOwn(fields, searchBy)) fault('INVALID_FILTER', 'Выберите поле поиска документов', 400);
  const query = String(value || '').trim().slice(0, 300);
  if (!query) return {};
  const pattern = searchBy === 'contractNumber' ? contractPattern(query) : ['date', 'contractDate'].includes(searchBy) ? datePattern(query) : escape(query);
  const conditions = fields[searchBy].map(field => ({ [field]: { $regex: pattern, $options: 'i' } }));
  if (searchBy === 'all') {
    conditions.push({ contractNumber: { $regex: contractPattern(query), $options: 'i' } });
    const dateQuery = datePattern(query);
    if (dateQuery !== 'a^') for (const field of ['date', 'incomingDate', 'contractDate']) conditions.push({ [field]: { $regex: dateQuery } });
  }
  return conditions.length === 1 ? conditions[0] : { $or: conditions };
}
module.exports = { documentSearch };
