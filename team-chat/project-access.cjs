'use strict';
const { ObjectId } = require('mongoose').mongo;
const { scopeQuery } = require('../mcp/finance.cjs');
const { fail } = require('./domain.cjs');
const restrictedProjects = team => !team.owner && Array.isArray(team.projectIds);
const canReadProject = (team, projectId) => !restrictedProjects(team) || team.projectIds.includes(projectId ? String(projectId) : '__none__');
const projectTaskAccess = team => restrictedProjects(team) ? { projectId:{ $in:team.projectIds.flatMap(id => id === '__none__' ? [null] : [id, new ObjectId(id)]) } } : {};
async function validateProjectIds(db, team, ids, session) {
  if (ids === null) return null;
  if (!Array.isArray(ids) || ids.length > 1000 || new Set(ids).size !== ids.length || ids.some(id => typeof id !== 'string' || (id !== '__none__' && !/^[a-f\d]{24}$/i.test(id)))) fail('Выберите проекты из списка');
  const selected = ids.filter(id => id !== '__none__');
  const rows = selected.length ? await db.collection('projects').find({ ...scopeQuery(team.scope, team.workspaceId), _id:{ $in:selected.flatMap(id => [id, new ObjectId(id)]) } }, { projection:{ _id:1 }, ...(session ? { session } : {}) }).toArray() : [];
  if (rows.length !== selected.length) fail('Проект недоступен в рабочей области', 403);
  return ids;
}
async function actorCanReadTask(coll, workspaceId, actorId, taskId, messageId) {
  if (actorId?.startsWith('owner:')) return true;
  if (!taskId && messageId) {
    const message = await coll('Messages').findOne({ _id:messageId, workspaceId, deletedAt:{ $exists:false } }, { projection:{ taskId:1 } });
    if (!message) return false;
    taskId = message.taskId;
  }
  if (!taskId) return true;
  const member = await coll('Members').findOne({ _id:actorId, workspaceId, status:'active' });
  if (!member) return false;
  if (!restrictedProjects(member)) return true;
  return !!await coll('Tasks').findOne({ _id:taskId, workspaceId, deletedAt:{ $exists:false }, ...projectTaskAccess(member) }, { projection:{ _id:1 } });
}
async function deniedOperationIds(coll, team, ids) {
  if (!restrictedProjects(team) || !ids.length) return new Set();
  const sources = await coll('Messages').find({ workspaceId:team.workspaceId, kind:'finance_operation', 'financeOperation.operationId':{ $in:ids }, taskId:{ $type:'string' }, deletedAt:{ $exists:false } }, { projection:{ taskId:1, financeOperation:1 } }).toArray();
  const tasks = await coll('Tasks').find({ workspaceId:team.workspaceId, _id:{ $in:sources.map(row => row.taskId) }, deletedAt:{ $exists:false }, ...projectTaskAccess(team) }, { projection:{ _id:1 } }).toArray();
  const allowed = new Set(tasks.map(row => row._id));
  return new Set(sources.filter(row => !allowed.has(row.taskId)).map(row => row.financeOperation.operationId));
}
async function redactMessages(coll, team, messages) {
  if (!restrictedProjects(team) || !messages.length) return;
  const replyIds = messages.map(row => row.replyTo?.messageId).filter(Boolean);
  const replies = replyIds.length ? await coll('Messages').find({ workspaceId:team.workspaceId, _id:{ $in:replyIds } }, { projection:{ _id:1, taskId:1 } }).toArray() : [];
  const ids = [...new Set([...messages, ...replies].map(row => row.taskId).filter(Boolean))];
  const allowed = new Set(ids.length ? (await coll('Tasks').find({ workspaceId:team.workspaceId, _id:{ $in:ids }, deletedAt:{ $exists:false }, ...projectTaskAccess(team) }, { projection:{ _id:1 } }).toArray()).map(row => row._id) : []);
  for (const row of messages) {
    if (row.taskId && !allowed.has(row.taskId)) {
      const safe = { _id:row._id, taskId:row.taskId, kind:row.kind, createdAt:row.createdAt, locked:true, text:'', attachments:[] };
      for (const key of Object.keys(row)) delete row[key];
      Object.assign(row, safe);
    } else if (row.replyTo) {
      const source = replies.find(reply => reply._id === row.replyTo.messageId);
      if (source?.taskId && !allowed.has(source.taskId)) row.replyTo = { messageId:source._id, authorName:'', text:'Задача недоступна', locked:true };
    }
  }
}
module.exports = { restrictedProjects, canReadProject, projectTaskAccess, validateProjectIds, actorCanReadTask, deniedOperationIds, redactMessages };
