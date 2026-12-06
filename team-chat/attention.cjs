'use strict';
const { createHash } = require('node:crypto');
const { fail } = require('./domain.cjs');
const { taskAccess } = require('./mcp-access.cjs');
const INTERVAL = 15 * 60 * 1000;
const key = (...parts) => createHash('sha256').update(parts.join(':')).digest('hex');
const revision = (type, row) => Number(type === 'task' ? row.version || 0 : row.contentVersion || 0);
function createAttention({ coll, Workspace, User }) {
  let indexes;
  const ready = () => indexes ||= Promise.all([
    coll('PushAttention').createIndex({ workspaceId: 1, actorId: 1, open: 1 }),
    coll('PushAttention').createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
    coll('PushReminderState').createIndex({ active: 1, nextAt: 1 }),
    coll('TaskReads').createIndex({ workspaceId: 1, taskId: 1, actorId: 1 }),
    coll('Acknowledgements').createIndex({ workspaceId: 1, sourceType: 1, sourceId: 1, revision: 1 }),
  ]).catch(error => { indexes = null; throw error; });
  async function role(workspaceId, actorId) {
    const workspace = await Workspace.findById(workspaceId).lean();
    if (!workspace) return null;
    if (actorId === 'owner:' + workspace.userId) return 'owner';
    const member = await coll('Members').findOne({ _id: actorId, workspaceId, status: 'active' });
    if (!member) return null;
    const settings = await coll('Settings').findOne({ _id: workspaceId });
    return require('./permissions.cjs').effectiveAccess(member, settings || {}).chat === false ? null : member.role;
  }
  async function track(event) {
    if (!event.attention) return new Map();
    await ready();
    const result = new Map(), now = new Date();
    const actors = [...new Set(event.attention.actorIds || [])].filter(actor => actor !== event.actorId);
    for (const actorId of actors) {
      if (!await require('./project-access.cjs').actorCanReadTask(coll, event.workspaceId, actorId, event.taskId || (event.attention.type === 'task' ? event.attention.id : null), event.messageId)) continue;
      const currentRole = await role(event.workspaceId, actorId);
      if (!currentRole || currentRole === 'director') continue;
      const source = event.attention;
      const kind = source.assignmentActorIds && !source.assignmentActorIds.includes(actorId) ? 'task_mention' : source.kind;
      const id = key(event.workspaceId, source.type, source.id, source.revision || 0, actorId, kind);
      const tracked = await coll('PushAttention').findOneAndUpdate({ _id: id }, { $setOnInsert: {
        workspaceId: event.workspaceId, actorId, sourceType: source.type, sourceId: source.id,
        revision: source.revision || 0, kind, createdAt: now, open: true,
        taskId: event.taskId || null, messageId: event.messageId || null,
        title: event.mentionActorIds?.includes(actorId) ? event.mentionTitle || event.title : event.title,
        body: event.body || '',
      } }, { upsert: true, returnDocument: 'after' });
      const reminder = key(event.workspaceId, actorId);
      if (tracked.open) await coll('PushReminderState').updateOne({ _id: reminder }, {
        $set: { workspaceId: event.workspaceId, actorId, active: true },
        $setOnInsert: { sequence: 0 }, $max: { lastInitialAt: tracked.createdAt, nextAt: new Date(tracked.createdAt.getTime() + INTERVAL) },
      }, { upsert: true });
      result.set(actorId, id);
    }
    return result;
  }
  async function pending(item, knownRole) {
    if (!item.open) return false;
    const currentRole = knownRole === undefined ? await role(item.workspaceId, item.actorId) : knownRole;
    if (!currentRole || currentRole === 'director') return false;
    const row = await coll(item.sourceType === 'task' ? 'Tasks' : 'Messages').findOne({ _id: item.sourceId, workspaceId: item.workspaceId, deletedAt: { $exists: false } });
    if (!row) return false;
    if (!await require('./project-access.cjs').actorCanReadTask(coll, item.workspaceId, item.actorId, item.sourceType === 'task' ? row._id : row.taskId)) return false;
    if (item.sourceType === 'task') {
      if (row.status === 'done' || (item.kind === 'assignment' ? !row.assigneeIds.includes(item.actorId) : !row.mentionActorIds?.includes(item.actorId))) return false;
      return !await coll('TaskReads').findOne({ workspaceId: item.workspaceId, taskId: row._id, actorId: item.actorId, version: { $gte: item.revision } });
    }
    if (row.taskId && !await coll('Tasks').findOne({ _id: row.taskId, workspaceId: item.workspaceId, deletedAt: { $exists: false } })) return false;
    if (item.kind === 'mention' && !row.mentions?.some(person => person.actorId === item.actorId)) return false;
    if (item.kind === 'approval' && row.approvalRequest?.recipients.find(person => person.actorId === item.actorId)?.state !== 'pending') return false;
    return !await coll('MessageReads').findOne({ workspaceId: item.workspaceId, messageId: row._id, actorId: item.actorId, visibilityConfirmed: true, contentVersion: { $gte: Number(row.contentVersion || 0) } });
  }
  async function source(req, type, id) {
    if (!['task', 'message'].includes(type) || !/^[a-f\d-]{36}$/i.test(id || '')) fail('Запись недоступна', 404);
    const row = await coll(type === 'task' ? 'Tasks' : 'Messages').findOne({ _id: id, workspaceId: req.team.workspaceId, deletedAt: { $exists: false }, ...(type === 'task' ? taskAccess(req.team) : {}) });
    if (!row) fail('Запись недоступна', 404);
    if (type === 'message' && row.taskId && !await coll('Tasks').findOne({ _id: row.taskId, workspaceId: row.workspaceId, deletedAt: { $exists: false }, ...taskAccess(req.team) })) fail('Задача недоступна', 404);
    return row;
  }
  function eligible(team, type, row) {
    return !team.owner && team.role === 'employee' && (type === 'task'
      ? row.creatorId !== team.actorId && [...row.assigneeIds, ...(row.mentionActorIds || [])].includes(team.actorId)
      : row.authorId !== team.actorId && (row.mentions?.some(person => person.actorId === team.actorId) || row.approvalRequest?.recipients.some(person => person.actorId === team.actorId)));
  }
  async function receipt(req, type, row) {
    const now = new Date(), version = revision(type, row), actorId = req.team.actorId;
    if (type === 'task') await coll('TaskReads').updateOne({ _id: key(row.workspaceId, row._id, actorId) }, {
      $set: { workspaceId: row.workspaceId, taskId: row._id, actorId, name: req.team.name, role: req.team.owner ? 'owner' : req.team.role, viewedAt: now }, $max: { version },
    }, { upsert: true });
    else await coll('MessageReads').updateOne({ _id: key(row.workspaceId, row._id, actorId) }, {
      $setOnInsert: { workspaceId: row.workspaceId, messageId: row._id, actorId, name: req.team.name, readAt: now },
      $set: { visibilityConfirmed: true }, $min: { visibleReadAt: now }, $max: { contentVersion: version, lastVisibleReadAt: now },
    }, { upsert: true });
  }
  async function decorate(req, type, rows) {
    if (!rows.length) return;
    const ids = rows.map(row => row._id);
    const [acks, reads] = await Promise.all([
      coll('Acknowledgements').find({ workspaceId: req.team.workspaceId, sourceType: type, sourceId: { $in: ids } }).toArray(),
      coll(type === 'task' ? 'TaskReads' : 'MessageReads').find({ workspaceId: req.team.workspaceId, [type === 'task' ? 'taskId' : 'messageId']: { $in: ids }, ...(type === 'message' ? { visibilityConfirmed: true } : {}) }).toArray(),
    ]);
    for (const row of rows) {
      const version = revision(type, row), full = req.team.owner || (type === 'task' ? row.creatorId : row.authorId) === req.team.actorId;
      row.attentionReceipt = {
        canAcknowledge: eligible(req.team, type, row),
        acknowledged: acks.some(ack => ack.sourceId === row._id && ack.revision === version && ack.actorId === req.team.actorId),
        readers: full ? reads.filter(read => (read.taskId || read.messageId) === row._id && Number(type === 'task' ? read.version : read.contentVersion) >= version).map(read => ({ actorId: read.actorId, name: read.name, at: read.viewedAt || read.lastVisibleReadAt || read.visibleReadAt })) : [],
        acknowledgements: full ? acks.filter(ack => ack.sourceId === row._id && ack.revision === version).map(ack => ({ actorId: ack.actorId, name: ack.name, at: ack.acknowledgedAt })) : [],
      };
    }
  }
  function register(router, { wrap, notify }) {
    router.post('/attention/:type/:id/:action', wrap(async (req, res) => {
      await ready();
      if (!['read', 'acknowledge'].includes(req.params.action) || req.body.visibilityConfirmed !== true) fail('Откройте запись');
      const type = req.params.type, row = await source(req, type, req.params.id);
      if (req.body.revision !== revision(type, row)) fail('Запись изменилась. Откройте её заново', 409);
      if (req.params.action === 'acknowledge') {
        if (!eligible(req.team, type, row)) fail('Подтверждение доступно адресованному сотруднику', 403);
        await coll('Acknowledgements').updateOne({ _id: key(row.workspaceId, type, row._id, revision(type, row), req.team.actorId) }, { $setOnInsert: {
          workspaceId: row.workspaceId, sourceType: type, sourceId: row._id, revision: revision(type, row), actorId: req.team.actorId, name: req.team.name, acknowledgedAt: new Date(),
        } }, { upsert: true });
      }
      await receipt(req, type, row);
      if (type === 'message') await coll('Messages').updateOne({ _id: row._id, workspaceId: row.workspaceId }, { $set: { updatedAt: new Date() } });
      await decorate(req, type, [row]); notify(req);
      res.json({ attentionReceipt: row.attentionReceipt });
    }));
  }
  async function mentionPeople(team, text, previous = []) {
    if (!String(text || '').includes('@')) return [];
    const people = (await coll('Members').find({ workspaceId: team.workspaceId, status: 'active' }, { projection: { _id: 1, name: 1 } }).toArray()).map(person => ({ actorId: person._id, name: person.name }));
    const workspace = await Workspace.findById(team.workspaceId).lean();
    const settings = await coll('Settings').findOne({ _id: team.workspaceId });
    const user = workspace && !settings?.ownerName && User ? await User.findById(workspace.userId).select('name').lean() : null;
    if (workspace && (settings?.ownerName || user?.name)) people.push({ actorId: 'owner:' + workspace.userId, name: settings?.ownerName || user.name });
    const active = new Set(people.map(person => person.actorId));
    const candidates = [...people, ...previous.filter(person => active.has(person.actorId))];
    const found = new Map();
    for (const match of text.matchAll(/(?:^|\s)@/gu)) {
      const rest = text.slice(match.index + match[0].length);
      const matching = candidates.filter(person => person.name && rest.startsWith(person.name) && !/[\p{L}\p{N}_]/u.test(rest.charAt(person.name.length))).sort((a, b) => b.name.length - a.name.length);
      const longest = new Map(matching.filter(person => person.name.length === matching[0]?.name.length).map(person => [person.actorId, person]));
      if (longest.size === 1) { const [id, person] = [...longest][0]; if (id !== team.actorId) found.set(id, person); }
    }
    return [...found.values()];
  }
  const mentions = async (team, text) => (await mentionPeople(team, text)).map(person => person.actorId);
  return { role, ready, track, pending, decorate, register, mentions, mentionPeople };
}
module.exports = { createAttention, INTERVAL, key };
