'use strict';
const { ObjectId } = require('mongoose').mongo;
const { fail } = require('./domain.cjs');
const { effectiveAccess } = require('./permissions.cjs');
const { scopeQuery, buildSnapshot, balances, today, PublicError } = require('../mcp/finance.cjs');
const { dateOnly } = require('../business/task-domain.cjs');
const sid = value => value ? String(value._id || value) : '';
const MAX_ROWS = 250000;
const EVENT_FIELDS = '_id date dateKey type amount accountId fromAccountId toAccountId isTransfer isWithdrawal transferGroupId transferPurpose transferReason excludeFromTotals offsetIncomeId linkedParentId isSplitParent isSplitChild isDeleted isWriteOff isWorkAct isRetailWriteOff retailWriteOff';

function registerWalletRoutes(router, { db, coll, wrap, finance }) {
  // This is a narrow wallet grant in the work chat, not access to the finance journal.
  async function grants(req) {
    if (req.team.mcp || req.teamMcpOwner) fail('Кошельки доступны в рабочем чате', 403);
    if (req.team.owner) return null;
    const [member, settings] = await Promise.all([
      coll('Members').findOne({ _id: req.team.actorId, workspaceId: req.team.workspaceId, status: 'active' }, { projection: { role: 1, accountIds: 1, access: 1, authEpoch: 1 } }),
      coll('Settings').findOne({ _id: req.team.workspaceId }, { projection: { roleAccess: 1 } }),
    ]);
    if (!member || (member.authEpoch || 0) !== (req.team.authEpoch || 0)) fail('Доступ сотрудника закрыт', 403);
    if (!effectiveAccess(member, settings || {}).chat) fail('Доступ к рабочему чату отключён', 403);
    return new Set((member.accountIds || []).map(sid));
  }
  router.get('/finance/wallets', wrap(async (req, res) => {
    res.set('Cache-Control', 'private, no-store');
    const allowed = await grants(req), asOf = today();
    const requestedEnd = req.query.to ? dateOnly(req.query.to) : null;
    if (requestedEnd && requestedEnd < asOf) fail('Дата прогноза не может быть раньше сегодняшней');
    if (!finance?.Event || allowed?.size === 0) return res.json({ wallets: [], asOf, forecastTo: requestedEnd || asOf });
    const scope = scopeQuery(req.team.scope, req.team.workspaceId);
    const accounts = await db().collection('accounts').find({ ...scope, ...(allowed ? { _id: { $in: [...allowed].filter(id => /^[a-f\d]{24}$/i.test(id)).flatMap(id => [new ObjectId(id), id]) } } : {}) }, {
      projection: { _id: 1, name: 1, initialBalance: 1, isExcluded: 1, order: 1 },
    }).sort({ order: 1, name: 1, _id: 1 }).toArray();
    if (!accounts.length) return res.json({ wallets: [], asOf, forecastTo: requestedEnd || asOf });
    const entities = { accounts: new Map(accounts.map(account => [sid(account), { ...account, _id: sid(account) }])) };
    // Read monetary fields only. Cross-wallet transfers must affect the granted side
    // even when the other wallet is not visible to this employee.
    const raw = await finance.Event.find(scope).select(EVENT_FIELDS.split(' ')).limit(MAX_ROWS + 1).maxTimeMS(30000).lean();
    if (raw.length > MAX_ROWS) fail('Слишком много операций для полного расчёта остатков', 409);
    let snapshot;
    try { snapshot = buildSnapshot(raw, entities); }
    catch (e) { if (e instanceof PublicError) fail(e.message, 409); throw e; }
    const ids = new Set(accounts.map(sid));
    const relevant = snapshot.rows.filter(row => [row.accountId, row.fromAccountId, row.toAccountId].some(id => ids.has(sid(id))));
    const forecastTo = requestedEnd || relevant.reduce((last, row) => row.day > last ? row.day : last, asOf);
    const days = new Map(snapshot.rows.flatMap(row => row.sourceIds.map(id => [id, row.day])));
    function atDate(end) {
      // Rebuild offsets for each cutoff: a future offset must not reduce today's cash.
      const dated = raw.filter(row => days.has(sid(row)) && days.get(sid(row)) <= end);
      try { return balances(buildSnapshot(dated, entities), { asOf: end }).accounts; }
      catch (e) { if (e instanceof PublicError) fail(e.message, 409); throw e; }
    }
    const current = new Map(atDate(asOf).map(row => [row.id, row.balance]));
    const future = forecastTo === asOf ? current : new Map(atDate(forecastTo).map(row => [row.id, row.balance]));
    // Recheck live grants after calculation so a concurrent revocation is respected.
    const latest = await grants(req);
    const visibleEnd = requestedEnd || relevant.filter(row => !latest || [row.accountId, row.fromAccountId, row.toAccountId].some(id => latest.has(sid(id)))).reduce((last, row) => row.day > last ? row.day : last, asOf);
    res.json({ asOf, forecastTo: visibleEnd, wallets: accounts.filter(account => !latest || latest.has(sid(account))).map(account => ({
      id: sid(account), name: account.name, hidden: account.isExcluded === true, order: account.order || 0,
      balance: current.get(sid(account)), futureBalance: future.get(sid(account)),
    })) });
  }));
}
module.exports = { registerWalletRoutes };
