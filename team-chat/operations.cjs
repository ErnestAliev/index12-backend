'use strict';
const { ObjectId } = require('mongoose').mongo;
const { fail } = require('./domain.cjs');
const { taskAccess } = require('./mcp-access.cjs');
const { scopeQuery, eventDay } = require('../mcp/finance.cjs');
const { fields, referenceFields, snapshot } = require('./operation-shares.cjs');
const { isSystemWithdrawal } = require('../utils/transferSemantics');
const { canReadAllOperations, operationCreator } = require('./operation-access.cjs');
const sid = value => value ? String(value._id || value) : '';
const valid = value => /^[a-f\d]{24}$/i.test(value || '');
function registerOperations(router, { db, coll, wrap, finance, User }) {
  router.get('/operations', wrap(async (req, res) => {
    if (req.team.access?.chat === false) fail('Доступ к рабочему чату отключён', 403);
    if (!finance?.Event) return res.json({ operations:[], total:0, allTotal:0, nextOffset:null, facets:{} });
    const query = req.query, offset = Number(query.offset || 0), limit = Number(query.limit || 80);
    if (!Number.isSafeInteger(offset) || offset < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 200) fail('Некорректная страница операций');
    if (query.type && !['income','expense','transfer'].includes(query.type)) fail('Выберите вид операции');
    if (query.phase && !['plan','fact'].includes(query.phase)) fail('Выберите план или факт');
    if (String(query.q || '').length > 300 || String(query.person || '').length > 100) fail('Слишком длинный запрос');
    for (const key of ['projectId','accountId','categoryId']) if (query[key] && !(key === 'projectId' && query[key] === '__none__') && !valid(query[key])) fail('Выберите запись из справочника');
    if (query.party && !/^(contractors|companies|individuals):[a-f\d]{24}$/i.test(query.party)) fail('Выберите контрагента');
    for (const key of ['from','to']) if (query[key]) require('../business/task-domain.cjs').dateOnly(query[key]);
    if (query.from && query.to && query.from > query.to) fail('Проверьте период');
    const workspaceId = req.team.workspaceId, scope = scopeQuery(req.team.scope, workspaceId);
    const tasks = await coll('Tasks').find({ workspaceId, deletedAt:{ $exists:false }, ...taskAccess(req.team) }, { projection:{ _id:1, description:1 } }).toArray();
    const taskNames = new Map(tasks.map(task => [task._id, task.description]));
    const messages = await coll('Messages').find({ workspaceId, deletedAt:{ $exists:false }, $and:[
      { kind:{ $in:['finance_operation','operation_share'] } },
      { $or:[{ taskId:null }, { taskId:{ $in:tasks.map(task => task._id) } }] },
    ] }, { projection:{ _id:1, taskId:1, kind:1, authorId:1, authorName:1, createdAt:1, financeOperation:1, operationShare:1, approvalRequest:1 } }).sort({ createdAt:1, _id:1 }).toArray();
    const sources = new Map();
    for (const message of messages) {
      const id = message.financeOperation?.operationId || message.operationShare?.operationId;
      if (!valid(id)) continue;
      if (!sources.has(id)) sources.set(id, []);
      sources.get(id).push(message);
    }
    const readAll = canReadAllOperations(req.team);
    const legacyOwnIds = [...sources].filter(([, linked]) => linked.some(message => message.kind === 'finance_operation' && message.authorId === req.team.actorId)).map(([id]) => id);
    const candidates = await finance.Event.find({
      ...scope, type:{ $in:['income','expense','transfer'] }, isSplitChild:{ $ne:true },
      ...(!readAll ? { $and:[{ $or:[{ createdBy:req.team.actorId }, { _id:{ $in:legacyOwnIds } }] }] } : {}),
    }).select(fields.join(' ')).lean();
    const denied = await require('./project-access.cjs').deniedOperationIds(coll, req.team, candidates.map(sid));
    const operations = candidates.filter(operation => !denied.has(sid(operation)) && (readAll || operationCreator(req.team, operation, sources.get(sid(operation))?.find(message => message.kind === 'finance_operation')) === req.team.actorId));
    const options = {};
    await Promise.all(Object.entries(referenceFields).map(async ([collection, keys]) => {
      const ids = operations.flatMap(operation => keys.flatMap(key => Array.isArray(operation[key]) ? operation[key] : [operation[key]]));
      if (collection === 'projects') ids.push(...operations.flatMap(operation => (operation.splitMeta || []).map(row => row.projectId)));
      if (collection === 'projects' && operations.some(operation => operation.projectScope === 'all')) {
        options.projects = await db().collection('projects').find(scope, { projection:{ _id:1, name:1 } }).sort({ name:1 }).toArray();
        return;
      }
      const unique = [...new Set(ids.map(sid).filter(valid))];
      options[collection] = unique.length ? await db().collection(collection).find({ ...scope, _id:{ $in:unique.flatMap(id => [new ObjectId(id), id]) } }, { projection:{ _id:1, name:1 } }).toArray() : [];
    }));
    const [members, settings, owner] = await Promise.all([
      coll('Members').find({ workspaceId }, { projection:{ _id:1, name:1 } }).toArray(),
      coll('Settings').findOne({ _id:workspaceId }),
      User ? User.findById(req.team.workspace.userId).select('name').lean() : null,
    ]);
    const ownerId = 'owner:' + req.team.workspace.userId;
    const names = new Map(members.map(person => [person._id, person.name]));
    names.set(ownerId, settings?.ownerName || owner?.name || 'Владелец');
    names.set(req.team.actorId, req.team.name);
    const today = new Intl.DateTimeFormat('en-CA', { timeZone:'Asia/Almaty', year:'numeric', month:'2-digit', day:'2-digit' }).format(new Date());
    const records = operations.map(operation => {
      const linked = sources.get(sid(operation)) || [], primary = linked.find(message => message.kind === 'finance_operation') || linked[0] || {};
      const creatorId = operationCreator(req.team, operation, linked.find(message => message.kind === 'finance_operation'));
      const date = eventDay(operation), view = snapshot(operation, options);
      const projectIds = [...new Set([sid(operation.projectId), ...(operation.splitMeta || []).map(row => sid(row.projectId))].filter(Boolean))];
      const accountIds = [...new Set([operation.accountId,operation.fromAccountId,operation.toAccountId].map(sid).filter(Boolean))];
      const categoryIds = [...new Set([operation.categoryId,...(operation.categoryIds || [])].map(sid).filter(Boolean))];
      const party = [['contractors',operation.contractorId],['companies',operation.counterpartyCompanyId],['individuals',operation.counterpartyIndividualId]].find(([,id]) => id);
      return {
        operationId:sid(operation), messageId:primary._id || null, taskId:primary.taskId || null, taskName:taskNames.get(primary.taskId) || '',
        creatorId, creatorName:names.get(creatorId) || (primary.authorId === creatorId ? primary.authorName : '') || 'Не указан',
        createdAt:operation.createdAt || primary.createdAt || null, date, phase:date > today ? 'plan' : 'fact',
        projectIds, projectScope:operation.projectScope, accountIds, categoryIds, party:party ? party[0]+':'+sid(party[1]) : '',
        financeOperation:{ ...view, date, isWithdrawal:isSystemWithdrawal(operation), description:operation.description || '', comment:operation.comment || '' },
        ...(primary.approvalRequest ? { approvalRequest:primary.approvalRequest } : {}),
      };
    }).sort((a,b) => b.date.localeCompare(a.date) || new Date(b.createdAt)-new Date(a.createdAt) || a.operationId.localeCompare(b.operationId));
    const people = [...new Map(records.filter(row => row.creatorId).map(row => [row.creatorId,{ id:row.creatorId, name:row.creatorName }])).values()].sort((a,b) => a.name.localeCompare(b.name,'ru'));
    const q = String(query.q || '').trim().toLocaleLowerCase('ru');
    const filtered = records.filter(row => (!query.type || row.financeOperation.type === query.type) && (!query.phase || row.phase === query.phase) &&
      (!query.person || row.creatorId === query.person) && (!query.projectId || (query.projectId === '__none__' ? !row.projectIds.length && row.projectScope !== 'all' : row.projectScope === 'all' || row.projectIds.includes(query.projectId))) &&
      (!query.accountId || row.accountIds.includes(query.accountId)) && (!query.categoryId || row.categoryIds.includes(query.categoryId)) && (!query.party || row.party === query.party) &&
      (!query.from || row.date >= query.from) && (!query.to || row.date <= query.to) &&
      (!q || [row.creatorName,row.taskName,...row.financeOperation.rows.map(field => field.value)].join(' ').toLocaleLowerCase('ru').includes(q)));
    res.json({ operations:filtered.slice(offset,offset+limit), total:filtered.length, allTotal:records.length, nextOffset:offset+limit < filtered.length ? offset+limit : null,
      facets:{ projects:options.projects, accounts:options.accounts, categories:options.categories, parties:[...options.contractors.map(row => ({id:'contractors:'+sid(row),name:row.name})),...options.companies.map(row => ({id:'companies:'+sid(row),name:row.name})),...options.individuals.map(row => ({id:'individuals:'+sid(row),name:row.name}))], people } });
  }));
}
module.exports = { registerOperations };
