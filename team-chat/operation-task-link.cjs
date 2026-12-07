'use strict';
const { createHash } = require('node:crypto');
const { ObjectId } = require('mongoose').mongo;
const fail = (message, status = 400) => { throw Object.assign(new Error(message), { status, statusCode:status }); };
const { referenceFields, snapshot } = require('./operation-shares.cjs');
const { scopeQuery, eventDay } = require('../mcp/finance.cjs');
const { isSystemWithdrawal } = require('../utils/transferSemantics');
const sid = value => String(value?._id || value || '');
const uuid = value => typeof value === 'string' && /^[a-f\d]{8}-[a-f\d]{4}-[a-f\d]{4}-[a-f\d]{4}-[a-f\d]{12}$/i.test(value);
function createOperationTaskLinks({ db, Workspace, history, publish }) {
  const c = name => db().collection('teamChat' + name);
  const options = () => history.current()?.session ? { session:history.current().session } : {};
  async function context(req) {
    const workspaceId = String(req.user.currentWorkspaceId || '');
    const workspace = await Workspace.findById(workspaceId).lean();
    if (!workspace || sid(workspace.userId) !== sid(req.user.id || req.user._id)) fail('Изменить привязку может владелец рабочего чата', 403);
    const settings = await c('Settings').findOne({ _id:workspaceId }, options());
    return { workspaceId, workspace, owner:true, actorId:'owner:' + workspace.userId, name:settings?.ownerName || req.user.name || 'Владелец', role:settings?.ownerRole || 'manager' };
  }
  async function prepare(req, data, previous) {
    if (!Object.hasOwn(data, 'taskId')) return false;
    if (data.taskId !== null && !uuid(data.taskId)) fail('Выберите задачу из списка');
    const original = previous && !Object.hasOwn(previous.toObject?.() || previous, 'taskId')
      ? await c('Messages').findOne({ workspaceId:String(req.user.currentWorkspaceId), kind:'finance_operation', 'financeOperation.operationId':sid(previous) }, { ...options(), projection:{ taskId:1 } }) : null;
    const oldTaskId = previous?.taskId || original?.taskId || null;
    if (data.taskId === oldTaskId) return false;
    const team = await context(req);
    if (data.taskId) {
      const guarded = await c('Tasks').updateOne({ _id:data.taskId, workspaceId:team.workspaceId, deletedAt:{ $exists:false } }, { $inc:{ operationLinkRevision:1 } }, options());
      if (!guarded.matchedCount) fail('Задача недоступна', 404);
    }
    return true;
  }
  async function sync(req, value) {
    const operation = value.toObject?.() || value;
    if (operation.isSplitChild) return;
    const workspaceId = String(req.user.currentWorkspaceId), operationId = sid(operation), taskId = operation.taskId || null;
    const existing = await c('Messages').findOne({ workspaceId, kind:'finance_operation', 'financeOperation.operationId':operationId }, options());
    if ((!taskId && (!existing || existing.deletedAt)) || (existing && !existing.deletedAt && (existing.taskId || null) === taskId)) return;
    const team = await context(req), at = new Date();
    let messageId = existing?._id;
    if (existing) {
      const move = { actorId:team.actorId, name:team.name, at, fromTaskId:existing.taskId || null, toTaskId:taskId };
      await c('Messages').updateOne({ _id:existing._id, workspaceId }, {
        $set:{ ...(taskId ? { taskId } : {}), updatedAt:at, movedAt:at, movedByName:team.name },
        $unset:{ ...(!taskId ? { taskId:'' } : {}), deletedAt:'', deletedBy:'', deletedWithTask:'', taskDeletionVersion:'' },
        $inc:{ version:1 }, $push:{ moveHistory:move },
      }, options());
      const recipients = existing.approvalRequest?.recipients?.map(person => person.actorId) || [];
      if (taskId && recipients.length) await c('Tasks').updateOne({ _id:taskId, workspaceId }, { $addToSet:{ approvalActorIds:{ $each:recipients } } }, options());
      await c('Messages').updateMany({ workspaceId, 'replyTo.messageId':messageId }, { $set:{ updatedAt:at } }, options());
      await c('PushAttention').updateMany({ workspaceId, sourceType:'message', sourceId:messageId }, { $set:{ taskId } }, options());
      await c('PushJobs').updateMany({ workspaceId, 'payload.messageId':messageId, done:false }, { $set:{ 'payload.taskId':taskId } }, options());
    } else {
      const scope = scopeQuery(String(operation.userId), workspaceId), catalogs = {};
      for (const [collection, keys] of Object.entries(referenceFields)) {
        const ids = keys.flatMap(key => Array.isArray(operation[key]) ? operation[key] : [operation[key]]).map(sid);
        if (collection === 'projects') ids.push(...(operation.splitMeta || []).map(row => sid(row.projectId)));
        const selected = [...new Set(ids.filter(id => /^[a-f\d]{24}$/i.test(id)))];
        catalogs[collection] = selected.length ? await db().collection(collection).find({ ...scope, _id:{ $in:selected.flatMap(id => [id,new ObjectId(id)]) } }, { ...options(), projection:{ _id:1, name:1 } }).toArray() : [];
      }
      const view = snapshot(operation, catalogs), creator = sid(operation.createdBy);
      const authorId = creator === sid(team.workspace.userId) || !creator ? team.actorId : creator;
      const member = authorId === team.actorId ? null : await c('Members').findOne({ _id:authorId, workspaceId }, { ...options(), projection:{ name:1, role:1 } });
      const authorName = member?.name || team.name;
      const hex = createHash('sha256').update(workspaceId + ':operation-task:' + operationId).digest('hex');
      messageId = `${hex.slice(0,8)}-${hex.slice(8,12)}-5${hex.slice(13,16)}-8${hex.slice(17,20)}-${hex.slice(20,32)}`;
      await c('Messages').insertOne({ _id:messageId, workspaceId, taskId, kind:'finance_operation', authorId, authorName, authorRole:member?.role || team.role,
        text:[view.title, String(operation.amount) + ' ₸', operation.description].filter(Boolean).join(' · '), attachments:[], version:0, contentVersion:0,
        createdAt:operation.createdAt || at, updatedAt:at,
        financeOperation:{ ...view, date:eventDay(operation), description:operation.description || '', comment:operation.comment || '', isWithdrawal:isSystemWithdrawal(operation), audit:{ createdAt:operation.createdAt || at, createdBy:authorId, createdByName:authorName } },
      }, options());
    }
    publish(team, { key:'operation-task-link:' + operationId + ':' + (operation.syncVersion || 0), taskId, messageId, title:team.name + ' · ' + (taskId ? 'Операция в задаче' : 'Операция в общем чате'), body:operation.description || ({income:'Доход',expense:'Расход',transfer:'Перевод'})[operation.type] });
  }
  return { prepare, sync };
}
module.exports = { createOperationTaskLinks };
