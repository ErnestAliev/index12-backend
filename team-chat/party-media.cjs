'use strict';
const { scopeQuery } = require('../mcp/finance.cjs');
const { reference } = require('./task-references.cjs');
const { taskAccess } = require('./mcp-access.cjs');
const { fail } = require('./domain.cjs');
const kinds = ['contractors', 'companies', 'individuals'];
async function directory(db, team) {
  const rows = await Promise.all(kinds.map(async kind => (await db.collection(kind).find(scopeQuery(team.scope, team.workspaceId), { projection: { _id: 1, name: 1 } }).toArray()).map(row => ({ kind, id: String(row._id), name: row.name || '' }))));
  return rows.flat().sort((a, b) => a.name.localeCompare(b.name, 'ru'));
}
function textReferences(text, rows, previous = []) {
  const result = [], seen = new Set();
  for (const match of String(text || '').matchAll(/Контрагент:\s*/gu)) {
    const rest = text.slice(match.index + match[0].length);
    const candidates = [...previous, ...rows].filter(row => row.name && rest.startsWith(row.name) && !/[\p{L}\p{N}]/u.test(rest.charAt(row.name.length))).sort((a, b) => b.name.length - a.name.length);
    const best = candidates.filter(row => row.name.length === candidates[0]?.name.length);
    const distinct = new Map(best.map(row => [row.kind + ':' + row.id, row]));
    if (distinct.size !== 1) continue;
    const [key, row] = [...distinct][0];
    if (!seen.has(key)) { seen.add(key); result.push(row); }
  }
  return result;
}
async function saveTextReferences(db, team, text, previous = [], selected = []) {
  if (!Array.isArray(selected) || selected.length > 50) fail('Проверьте ссылки на контрагентов');
  const explicit = [];
  for (const row of selected) {
    if (!row || !kinds.includes(row.kind) || typeof row.name !== 'string' || row.name.length > 2000) fail('Проверьте ссылку на контрагента');
    if (!String(text || '').includes('Контрагент: ' + row.name)) continue;
    await reference(db, team.scope, team.workspaceId, row.kind, row.id);
    explicit.push({ kind: row.kind, id: row.id, name: row.name });
  }
  if (!String(text || '').includes('Контрагент:')) return [];
  const rows = textReferences(text, await directory(db, team), previous);
  return [...new Map([...rows, ...explicit].map(row => [row.kind + ':' + row.id, row])).values()];
}
async function partyContext(db, team, party) {
  if (!team.owner) fail('Карточки контрагентов доступны владельцу', 403);
  if (!party || !kinds.includes(party.kind)) fail('Выберите контрагента');
  const entity = await reference(db, team.scope, team.workspaceId, party.kind, party.id);
  const live = { workspaceId: team.workspaceId, deletedAt: { $exists: false } };
  const tasks = await db.collection('teamChatTasks').find({ ...live, ...taskAccess(team) }, { projection: { _id: 1, description: 1, party: 1, parentTaskId: 1, partyReferences: 1, attachments: 1, status: 1, creatorName: 1, createdAt: 1, updatedAt: 1, projectName: 1 } }).toArray();
  const messages = await db.collection('teamChatMessages').find({ ...live, $or: [{ taskId: null }, { taskId: { $in: tasks.map(row => row._id) } }] }, { projection: { _id: 1, taskId: 1, text: 1, partyReferences: 1, contextParty: 1, attachments: 1, authorName: 1, createdAt: 1 } }).toArray();
  const rows = await directory(db, team);
  const matches = row => (row.contextParty?.kind === party.kind && row.contextParty?.id === party.id) || (row.party?.kind === party.kind && row.party?.id === party.id) || (row.partyReferences || textReferences(row.description || row.text, rows)).some(ref => ref.kind === party.kind && ref.id === party.id);
  const taskIds = new Set(tasks.filter(matches).map(row => row._id));
  for (const row of messages) if (row.taskId && matches(row)) taskIds.add(row.taskId);
  let changed = true;
  while (changed) {
    changed = false;
    for (const task of tasks) if (!task.party && taskIds.has(task.parentTaskId) && !taskIds.has(task._id)) { taskIds.add(task._id); changed = true; }
  }
  const relatedTasks = tasks.filter(row => taskIds.has(row._id));
  const relatedMessages = messages.filter(row => taskIds.has(row.taskId) || matches(row));
  const fileIds = new Set([...relatedTasks, ...relatedMessages].flatMap(row => (row.attachments || []).map(file => file.fileId)));
  return { entity, tasks: relatedTasks.sort((a,b) => new Date(b.updatedAt || b.createdAt) - new Date(a.updatedAt || a.createdAt)), messages: relatedMessages.sort((a,b) => new Date(b.createdAt) - new Date(a.createdAt)), fileIds };
}
module.exports = { saveTextReferences, partyContext, directory };
