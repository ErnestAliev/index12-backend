'use strict';
const { createHash, randomUUID } = require('node:crypto');
const { ReadClient } = require('./read-client.cjs');
const { fault, GUID, ZERO } = require('./purchase-domain.cjs');
const { fileBuffer } = require('../../codex/files.cjs');
const { EXTRA_FIELDS, ESF_FIELDS, direction, directionFilter, loadContracts, documentExtras, esfDetails } = require('./document-details.cjs');
const { documentSearch } = require('./document-search.cjs');

const GROUPS = [
  { id: 'esf', label: 'ЭСФ' },
  { id: 'acts', label: 'АВР и услуги' },
  { id: 'supplier', label: 'Счета поставщиков' },
  { id: 'customer', label: 'Счета покупателям' },
  { id: 'vat', label: 'Счета-фактуры' },
  { id: 'other', label: 'Другие документы' },
];
const TITLES = {
  Document_ЭСФ: 'ЭСФ',
  Document_СчетНаОплатуПоставщика: 'Счёт на оплату поставщика',
  Document_СчетНаОплатуПокупателю: 'Счёт на оплату покупателю',
  Document_СчетФактураПолученный: 'Счёт-фактура полученный',
  Document_СчетФактураВыданный: 'Счёт-фактура выданный',
  Document_РеализацияТоваровУслуг: 'Реализация товаров и услуг',
  Document_ПоступлениеТоваровУслуг: 'Поступление товаров и услуг',
  Document_АктОбОказанииПроизводственныхУслуг: 'Акт об оказании производственных услуг',
};
const title = name => TITLES[name] || name.replace(/^Document_/, '').replace(/([а-яёa-z])([А-ЯЁA-Z])/g, '$1 $2');
function group(name) {
  if (name === 'Document_ЭСФ') return 'esf';
  if (name === 'Document_СчетНаОплатуПоставщика') return 'supplier';
  if (name === 'Document_СчетНаОплатуПокупателю') return 'customer';
  if (name.includes('СчетФактура')) return 'vat';
  if (/Акт|Услуг/.test(name)) return 'acts';
  return 'other';
}
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const rootDocument = set => set.name.startsWith('Document_') && set.keys.length === 1 && set.keys[0] === 'Ref_Key';
const FIELDS = ['Ref_Key', 'DataVersion', 'Number', 'Date', 'DeletionMark', 'Posted', 'Организация_Key', 'Контрагент_Key', 'СуммаДокумента', 'ВалютаДокумента_Key', 'Комментарий', 'Направление', 'Статус', 'РегистрационныйНомер', 'НомерВходящегоДокумента', 'ДатаВходящегоДокумента', ...EXTRA_FIELDS];
const leaseMs = 5 * 60000;
const INDEX_VERSION = 2;
const searchableText = row => [row.type, row.number, row.incomingNumber, row.registrationNumber, row.organization, row.party, row.comment, row.contractNumber, row.contractName, row.additionalInformation].join(' ').toLocaleLowerCase('ru');

function registerDocumentLibraryRoutes(router, { db, env = process.env, guard = async () => {}, clientFactory = () => new ReadClient(env) }) {
  const documents = () => db().collection('onecDocumentLibrary');
  const syncs = () => db().collection('onecDocumentLibrarySync');
  let indexes;
  const ready = () => indexes ||= documents().createIndex({ workspaceId: 1, connectionKey: 1, group: 1, date: -1, _id: 1 }).catch(e => { indexes = null; throw e; });
  const scope = req => ({ workspaceId: String(req.cachedWorkspace._id), connectionKey: digest([env.ONEC_BASE_URL.replace(/\/?$/, '/'), env.ONEC_USERNAME]) });
  const printConnectionKey = () => createHash('sha256').update(env.ONEC_BASE_URL.replace(/\/?$/, '/')).digest('hex');
  const syncId = scope => digest(scope);
  const use = fn => async (req, res, next) => {
    try {
      if (env.ONEC_WORKSPACE_ID !== String(req.cachedWorkspace._id) || !env.ONEC_BASE_URL || !env.ONEC_USERNAME || !env.ONEC_PASSWORD)
        fault('ONEC_NOT_CONFIGURED', '1С не подключена к этой рабочей области', 503);
      await guard(req); await ready();
      res.set('Cache-Control', 'private, no-store');
      await fn(req, res, scope(req), clientFactory());
    } catch (e) { next(e); }
  };
  const publicSync = row => row ? {
    running: row.status === 'running' && new Date(row.leaseUntil).getTime() > Date.now(),
    interrupted: row.status === 'running' && new Date(row.leaseUntil).getTime() <= Date.now(),
    status: row.status, startedAt: row.startedAt, finishedAt: row.finishedAt,
    needsRefresh: row.indexVersion !== INDEX_VERSION && row.attemptedIndexVersion !== INDEX_VERSION,
    lastSuccessAt: row.lastSuccessAt, currentType: row.currentType,
    processed: row.processed || 0, completedTypes: row.completedTypes || 0, totalTypes: row.totalTypes || 0,
    errors: row.errors || [],
  } : { running: false, status: 'empty', processed: 0, errors: [] };
  const publicDocument = row => {
    const { search, seenRun, workspaceId, connectionKey, ...result } = row;
    return { ...result, id: result._id, flow: direction(result.collection, result.direction) };
  };
  const errorText = e => e.public || /^(HTTP_|NETWORK_|INVALID_|NOT_PUBLISHED|RESPONSE_)/.test(e.code || '') ? e.message.slice(0, 1600) : 'Не удалось обновить документы 1С. Нажмите «Обновить» повторно';
  async function savedPdfs(scope, invoices, includeData = false) {
    if (!invoices.length) return [];
    const plans = await db().collection('onecInvoicePlans').find({ workspaceId: scope.workspaceId, connectionKey: printConnectionKey(), 'steps.invoice.id': { $in: invoices.map(row => row.ref) } }, { projection: { printArtifact: 1, nativePrintArtifact: 1 } }).toArray();
    const keys = plans.flatMap(plan => [plan.nativePrintArtifact?.key, plan.printArtifact?.key]).filter(Boolean);
    if (!keys.length) return [];
    return db().collection('onecInvoicePrintFiles').find({ _id: { $in: keys }, workspaceId: scope.workspaceId, source: { $in: ['ONEC_NATIVE', 'INDEX12_FROM_SAVED_ONEC'] } }, includeData ? {} : { projection: { data: 0 } }).sort({ createdAt: -1 }).toArray();
  }

  // Resolve only references published by this base, never guessed catalog URLs.
  async function resolveNames(client, sets, schema, rows, cache, warnings) {
    for (const [key, navName] of [['Организация_Key', 'Организация'], ['Контрагент_Key', 'Контрагент'], ['ВалютаДокумента_Key', 'ВалютаДокумента'], ['Валюта_Key', 'Валюта']]) {
      const target = schema.navigation?.find(nav => nav.name === navName)?.target;
      const catalog = sets.find(set => set.name === target && set.properties.some(p => p.name === 'Description'));
      if (!catalog || catalog.keys.length !== 1 || catalog.keys[0] !== 'Ref_Key') continue;
      const ids = [...new Set(rows.map(row => row[key]).filter(id => GUID.test(id || '') && id !== ZERO && !cache.has(`${target}:${id}`)))];
      for (let i = 0; i < ids.length; i += 40) {
        const batch = ids.slice(i, i + 40);
        try {
          const { rows: refs } = await client.query({ collection: target, filter: batch.map(id => `Ref_Key eq guid'${id}'`).join(' or '), top: 40, select: 'Ref_Key,Description' });
          for (const id of batch) cache.set(`${target}:${id}`, '');
          for (const ref of refs) cache.set(`${target}:${ref.Ref_Key}`, String(ref.Description || ''));
        } catch (e) {
          for (const id of batch) cache.set(`${target}:${id}`, '');
          if (!warnings.some(w => w.collection === target)) warnings.push({ collection: target, label: title(target), message: errorText(e) });
        }
      }
    }
    return (key, navName, row) => cache.get(`${schema.navigation?.find(nav => nav.name === navName)?.target}:${row[key]}`) || '';
  }

  async function refresh(scope, runId, client) {
    const lock = { _id: syncId(scope), runId, status: 'running' }, errors = [], names = new Map(), contracts = new Map();
    let processed = 0, completedTypes = 0;
    const held = async () => !!(await syncs().updateOne(lock, { $set: { leaseUntil: new Date(Date.now() + leaseMs) } })).matchedCount;
    try {
      const sets = await client.metadata({ refresh: true });
      const priority = set => set.name === 'Document_ЭСФ' ? 0 : group(set.name) === 'acts' ? 1 : 2;
      const types = sets.filter(rootDocument).sort((a, b) => priority(a) - priority(b));
      if (!types.length) fault('NOT_PUBLISHED', 'В подключении 1С не опубликованы документы', 424);
      if (!await held()) return;
      await syncs().updateOne(lock, { $set: { totalTypes: types.length } });
      for (const schema of types) {
        if (!await held()) return;
        await syncs().updateOne(lock, { $set: { currentType: title(schema.name) } });
        try {
          let skip = 0, more = true;
          const fields = FIELDS.filter(name => schema.properties.some(p => p.name === name));
          while (more) {
            if (!await held()) return;
            const page = await client.query({ collection: schema.name, top: 100, skip, select: fields.join(','), orderBy: 'Ref_Key' });
            if (page.rows.some(row => !GUID.test(row.Ref_Key || ''))) fault('INVALID_RESPONSE', 'В списке 1С отсутствуют ссылки документов', 424);
            const name = await resolveNames(client, sets, schema, page.rows, names, errors);
            try { await loadContracts(client, sets, schema, page.rows, contracts); }
            catch (e) { if (!errors.some(error => error.collection === schema.name && error.field === 'contract')) errors.push({ collection: schema.name, field: 'contract', label: `${title(schema.name)} · договоры`, message: errorText(e) }); }
            if (!await held()) return;
            const operations = page.rows.filter(row => GUID.test(row.Ref_Key || '')).map(row => {
              const entry = {
                ...scope, collection: schema.name, ref: row.Ref_Key, type: title(schema.name), group: group(schema.name),
                number: String(row.Number || ''), date: String(row.Date || ''), dataVersion: row.DataVersion || '',
                deleted: row.DeletionMark === true, posted: row.Posted === true,
                organizationRef: row.Организация_Key || null, organization: name('Организация_Key', 'Организация', row),
                partyRef: row.Контрагент_Key || null, party: name('Контрагент_Key', 'Контрагент', row),
                currency: name('ВалютаДокумента_Key', 'ВалютаДокумента', row) || name('Валюта_Key', 'Валюта', row) || String(row.ВалютаКод || ''),
                amount: row.СуммаДокумента == null ? null : String(row.СуммаДокумента),
                comment: String(row.Комментарий || '').slice(0, 10000), direction: String(row.Направление || ''),
                documentStatus: String(row.Статус || ''), registrationNumber: String(row.РегистрационныйНомер || ''),
                incomingNumber: String(row.НомерВходящегоДокумента || ''), incomingDate: String(row.ДатаВходящегоДокумента || ''),
                ...documentExtras(schema, row, contracts),
                missing: false, seenRun: runId, syncedAt: new Date(), indexVersion: INDEX_VERSION,
              };
              entry.search = searchableText(entry);
              return { updateOne: { filter: { _id: digest([scope, schema.name, row.Ref_Key]) }, update: { $set: entry }, upsert: true } };
            });
            if (operations.length) await documents().bulkWrite(operations, { ordered: false });
            processed += operations.length; skip += page.rows.length; more = page.hasMore && page.rows.length > 0;
            await syncs().updateOne(lock, { $set: { processed, leaseUntil: new Date(Date.now() + leaseMs) } });
          }
          // Only a complete, successful scan can mark previously seen entries unavailable.
          if (!await held()) return;
          await documents().updateMany({ ...scope, collection: schema.name, seenRun: { $ne: runId } }, { $set: { missing: true } });
        } catch (e) { errors.push({ collection: schema.name, label: title(schema.name), message: errorText(e) }); }
        completedTypes++;
        await syncs().updateOne(lock, { $set: { completedTypes, errors: errors.slice(0, 150) } });
      }
      await syncs().updateOne(lock, { $set: { status: errors.length ? 'partial' : 'complete', finishedAt: new Date(), leaseUntil: null, currentType: '', errors: errors.slice(0, 150), ...(!errors.length ? { lastSuccessAt: new Date(), indexVersion: INDEX_VERSION } : {}) } });
    } catch (e) {
      await syncs().updateOne(lock, { $set: { status: 'error', finishedAt: new Date(), leaseUntil: null, errors: [{ message: errorText(e) }] } });
    }
  }

  router.post('/onec/documents/refresh', use(async (req, res, scope, client) => {
    const id = syncId(scope), now = new Date(), runId = randomUUID();
    try { await syncs().updateOne({ _id: id }, { $setOnInsert: { ...scope, status: 'empty', leaseUntil: null } }, { upsert: true }); }
    catch (e) { if (e.code !== 11000) throw e; }
    const claim = await syncs().updateOne({ _id: id, $or: [{ status: { $ne: 'running' } }, { leaseUntil: { $lte: now } }] }, { $set: { status: 'running', runId, startedAt: now, finishedAt: null, leaseUntil: new Date(Date.now() + leaseMs), processed: 0, completedTypes: 0, totalTypes: 0, currentType: '', errors: [], attemptedIndexVersion: INDEX_VERSION } });
    const state = publicSync(await syncs().findOne({ _id: id }));
    res.status(202).json({ accepted: !!claim.modifiedCount, sync: state });
    if (claim.modifiedCount) setImmediate(() => refresh(scope, runId, client).catch(() => {
      // A database outage must not become an unhandled rejection; the lease permits retry.
      console.error('[onec.documents] Background refresh interrupted');
    }));
  }));

  router.get('/onec/documents', use(async (req, res, scope) => {
    if (req.query.direction && !['incoming', 'outgoing'].includes(req.query.direction)) fault('INVALID_FILTER', 'Проверьте направление документа', 400);
    const filter = { ...scope, missing: { $ne: true }, deleted: false, ...directionFilter(req.query.direction) };
    if (GROUPS.some(g => g.id === req.query.group)) filter.group = req.query.group;
    if (req.query.collection) filter.collection = String(req.query.collection).slice(0, 200);
    for (const key of ['organizationRef', 'partyRef']) if (req.query[key]) {
      if (!GUID.test(req.query[key])) fault('INVALID_FILTER', 'Проверьте фильтры документов', 400);
      filter[key] = req.query[key];
    }
    const search = documentSearch(req.query.q, req.query.searchBy || 'all');
    if (Object.keys(search).length) filter.$and = [search];
    for (const key of ['from', 'to']) if (req.query[key]) {
      if (!/^\d{4}-\d{2}-\d{2}$/.test(req.query[key])) fault('INVALID_FILTER', 'Проверьте даты фильтра', 400);
      filter.date ||= {}; filter.date[key === 'from' ? '$gte' : '$lte'] = req.query[key] + (key === 'from' ? 'T00:00:00' : 'T23:59:59');
    }
    const offset = Math.max(0, Math.min(10000000, Number.parseInt(req.query.offset, 10) || 0)), limit = 80;
    const base = { ...scope, missing: { $ne: true }, deleted: false, ...directionFilter(req.query.direction) };
    const [rows, total, allTotal, counts, types, organizations, parties, state] = await Promise.all([
      documents().find(filter, { projection: { search: 0, seenRun: 0 } }).sort({ date: -1, _id: 1 }).skip(offset).limit(limit).toArray(),
      documents().countDocuments(filter), documents().countDocuments(base),
      documents().aggregate([{ $match: base }, { $group: { _id: '$group', count: { $sum: 1 } } }]).toArray(),
      documents().aggregate([{ $match: base }, { $group: { _id: '$collection', name: { $first: '$type' }, group: { $first: '$group' } } }, { $sort: { name: 1 } }]).toArray(),
      documents().aggregate([{ $match: { ...base, organization: { $ne: '' } } }, { $group: { _id: '$organizationRef', name: { $first: '$organization' } } }, { $sort: { name: 1 } }]).toArray(),
      documents().aggregate([{ $match: { ...base, party: { $ne: '' } } }, { $group: { _id: '$partyRef', name: { $first: '$party' } } }, { $sort: { name: 1 } }]).toArray(),
      syncs().findOne({ _id: syncId(scope) }),
    ]);
    // These are already saved files, not newly generated print forms.
    const invoices = rows.filter(row => row.collection === 'Document_СчетНаОплатуПокупателю');
    const saved = await savedPdfs(scope, invoices);
    res.json({ documents: rows.map(row => {
      const pdf = saved.find(file => file.invoiceRef === row.ref && file.dataVersion === row.dataVersion && file.organizationRef === row.organizationRef);
      return { ...publicDocument(row), pdf: pdf ? { source: pdf.source } : null };
    }), total, allTotal, nextOffset: offset + rows.length < total ? offset + rows.length : null,
    groups: GROUPS.map(g => ({ ...g, count: counts.find(c => c._id === g.id)?.count || 0 })), types, organizations, parties, sync: publicSync(state) });
  }));

  router.get('/onec/documents/:id', use(async (req, res, scope, client) => {
    const indexed = await documents().findOne({ _id: String(req.params.id), ...scope, missing: false, deleted: false });
    if (!indexed) fault('DOCUMENT_NOT_FOUND', 'Документ недоступен', 404);
    const sets = await client.metadata(), schema = await client.schema(indexed.collection);
    const fields = [...new Set([...FIELDS, ...(indexed.collection === 'Document_ЭСФ' ? ESF_FIELDS : [])])].filter(field => schema.properties.some(p => p.name === field));
    const { rows } = await client.query({ collection: indexed.collection, filter: `Ref_Key eq guid'${indexed.ref}'`, top: 1, select: fields.join(',') });
    const row = rows[0];
    if (!row || row.DeletionMark) fault('DOCUMENT_NOT_FOUND', 'Документ удалён или недоступен в 1С. Обновите список', 404);
    if (row.Ref_Key !== indexed.ref) fault('INVALID_RESPONSE', '1С вернула другой документ', 424);
    const warnings = [], contracts = new Map();
    const name = await resolveNames(client, sets, schema, [row], new Map(), warnings);
    try { await loadContracts(client, sets, schema, [row], contracts); }
    catch (e) { warnings.push({ label: 'Договор', message: errorText(e) }); }
    const current = { ...publicDocument(indexed), ...documentExtras(schema, row, contracts), number: String(row.Number || ''), date: String(row.Date || ''),
      dataVersion: row.DataVersion, organizationRef: row.Организация_Key || null, partyRef: row.Контрагент_Key || null,
      organization: name('Организация_Key', 'Организация', row), party: name('Контрагент_Key', 'Контрагент', row),
      currency: name('ВалютаДокумента_Key', 'ВалютаДокумента', row) || name('Валюта_Key', 'Валюта', row) || String(row.ВалютаКод || ''),
      amount: row.СуммаДокумента == null ? null : String(row.СуммаДокумента), comment: String(row.Комментарий || ''), direction: String(row.Направление || ''),
      posted: row.Posted === true, registrationNumber: String(row.РегистрационныйНомер || ''), documentStatus: String(row.Статус || ''),
      incomingNumber: String(row.НомерВходящегоДокумента || ''), incomingDate: String(row.ДатаВходящегоДокумента || ''), syncedAt: new Date() };
    // Fresh card data must also become searchable. Do not overwrite a concurrent refresh.
    const { _id, id, ...cacheEntry } = current;
    try {
      await documents().updateOne({ _id: indexed._id, ...scope, dataVersion: indexed.dataVersion }, { $set: { ...cacheEntry, indexVersion: INDEX_VERSION, search: searchableText(current) } });
    } catch {
      warnings.push({ label: 'Поиск', message: 'Не удалось сохранить сведения для поиска. Нажмите «Обновить»' });
    }
    const pdf = (await savedPdfs(scope, current.collection === 'Document_СчетНаОплатуПокупателю' ? [current] : [])).find(file => file.invoiceRef === current.ref && file.organizationRef === current.organizationRef && file.dataVersion === current.dataVersion);
    res.json({ document: { ...current, pdf: pdf ? { source: pdf.source } : null }, esf: indexed.collection === 'Document_ЭСФ' ? esfDetails(row) : null, warnings });
  }));

  router.get('/onec/documents/:id/pdf', use(async (req, res, scope, client) => {
    const row = await documents().findOne({ _id: String(req.params.id), ...scope, missing: false, deleted: false, collection: 'Document_СчетНаОплатуПокупателю' });
    if (!row) fault('DOCUMENT_NOT_FOUND', 'Документ недоступен', 404);
    const { rows } = await client.query({ collection: row.collection, filter: `Ref_Key eq guid'${row.ref}'`, top: 1, select: 'Ref_Key,DataVersion,DeletionMark,Организация_Key' });
    const current = rows[0];
    if (!current || current.DeletionMark || current.DataVersion !== row.dataVersion || current.Организация_Key !== row.organizationRef)
      fault('DOCUMENT_CHANGED', 'Документ изменился в 1С. Обновите список; прежний PDF не скачан', 409);
    const pdf = (await savedPdfs(scope, [row], true)).find(file => file.invoiceRef === row.ref && file.organizationRef === row.organizationRef && file.dataVersion === current.DataVersion);
    if (!pdf) fault('PDF_UNAVAILABLE', 'Для этого документа нет сохранённого PDF', 404);
    const bytes = fileBuffer(pdf);
    if (bytes.subarray(0, 5).toString() !== '%PDF-') fault('INVALID_PDF', 'Сохранённый файл повреждён', 409);
    const filename = `Счёт-${row.number || row.ref}.pdf`.replace(/[\r\n/\\]/g, '_');
    res.set({ 'Content-Type': 'application/pdf', 'Content-Disposition': `attachment; filename="invoice.pdf"; filename*=UTF-8''${encodeURIComponent(filename)}`, 'X-Content-Type-Options': 'nosniff' }).send(bytes);
  }));
}
module.exports = { registerDocumentLibraryRoutes };
