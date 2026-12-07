'use strict';
const { fail } = require('./domain.cjs');
const { taskAccess } = require('./mcp-access.cjs');
const { scopeQuery } = require('../mcp/finance.cjs');
const uuid = value => typeof value === 'string' && /^[a-f\d]{8}-[a-f\d]{4}-[a-f\d]{4}-[a-f\d]{4}-[a-f\d]{12}$/i.test(value);
function registerMessageMove(router, { db, coll, wrap, notify, load, decorate, currentSession, Event, onOperationUpdated }) {
  router.post('/messages/:id/move', wrap(async (req, res) => {
    const { taskId, requestId, expectedVersion } = req.body;
    if (!Object.hasOwn(req.body, 'taskId') || (taskId !== null && !uuid(taskId)) || !uuid(requestId) || !Number.isSafeInteger(expectedVersion) || expectedVersion < 0) fail('Выберите задачу и откройте актуальное сообщение');
    const shared = currentSession?.(), session = shared || db().client.startSession();
    let message, changedOperation, moved = false, replayed = false;
    const work = async () => {
      moved = false; replayed = false; changedOperation = null;
      const row = await load(req, { session });
      if (['task', 'request'].includes(row.kind)) fail('Выберите сообщение или вложение', 400);
      if (!req.team.owner && row.authorId !== req.team.actorId) fail('Перемещать сообщение может его автор или владелец системы', 403);
      if (taskId && !await coll('Tasks').findOne({ _id:taskId, workspaceId:req.team.workspaceId, deletedAt:{ $exists:false }, ...taskAccess(req.team) }, { session, projection:{ _id:1 } })) fail('Задача недоступна', 404);
      if (row.lastMove?.requestId === requestId && row.lastMove.actorId === req.team.actorId) {
        if (row.lastMove.toTaskId !== taskId) fail('Ключ перемещения уже использован', 409);
        message = row; replayed = true; return;
      }
      if (Number(row.version || 0) !== expectedVersion) fail('Сообщение изменилось. Откройте его заново', 409);
      if ((row.taskId || null) === taskId) { message = row; replayed = true; return; }
      const at = new Date(), move = { requestId, actorId:req.team.actorId, name:req.team.name, at, fromTaskId:row.taskId || null, toTaskId:taskId };
      const recipients = row.approvalRequest?.recipients?.map(person => person.actorId) || [];
      for (const id of [row.taskId, taskId].filter(Boolean)) {
        const guarded = await coll('Tasks').updateOne({ _id:id, workspaceId:req.team.workspaceId, deletedAt:{ $exists:false }, ...taskAccess(req.team) }, {
          $inc:{ discussionRevision:1 },
          ...(id === taskId && recipients.length ? { $addToSet:{ approvalActorIds:{ $each:recipients } } } : {}),
        }, { session });
        if (!guarded.matchedCount) fail('Задача недоступна', 404);
      }
      message = await coll('Messages').findOneAndUpdate({ _id:row._id, workspaceId:row.workspaceId, deletedAt:{ $exists:false }, ...(expectedVersion === 0 ? { $or:[{ version:0 },{ version:{ $exists:false } }] } : { version:expectedVersion }) }, {
        $set:{ ...(taskId ? { taskId } : {}), lastMove:move, movedAt:at, movedByName:req.team.name, updatedAt:at },
        ...(!taskId ? { $unset:{ taskId:'' } } : {}),
        $inc:{ version:1 }, $push:{ moveHistory:move },
      }, { session, returnDocument:'after', projection:{ editHistory:0, approvalArchive:0 } });
      if (!message) fail('Сообщение изменилось. Откройте его заново', 409);
      if (Event && row.kind === 'finance_operation' && /^[a-f\d]{24}$/i.test(row.financeOperation?.operationId || '')) {
        changedOperation = await Event.findOneAndUpdate({ ...scopeQuery(req.team.scope, row.workspaceId), _id:row.financeOperation.operationId }, { $set:{ taskId }, $inc:{ syncVersion:1 } }, { session, new:true });
      }
      await coll('Messages').updateMany({ workspaceId:row.workspaceId, 'replyTo.messageId':row._id }, { $set:{ updatedAt:at } }, { session });
      await coll('PushAttention').updateMany({ workspaceId:row.workspaceId, sourceType:'message', sourceId:row._id }, { $set:{ taskId } }, { session });
      await coll('PushJobs').updateMany({ workspaceId:row.workspaceId, 'payload.messageId':row._id, done:false }, { $set:{ 'payload.taskId':taskId } }, { session });
      moved = true;
    };
    try { if (shared) await work(); else await session.withTransaction(work); }
    finally { if (!shared) await session.endSession(); }
    if (changedOperation) await onOperationUpdated?.(req, changedOperation);
    if (moved) notify(req, { key:'message-move:' + message._id + ':' + requestId, taskId, messageId:message._id, title:req.team.name + ' · Перемещено в ' + (taskId ? 'задачу' : 'общий чат'), body:message.text || message.attachments?.[0]?.name || 'Карточка сообщения' });
    await decorate(req, [message]);
    res.json({ message, movedMessageId:message._id, replayed });
  }));
}
module.exports = { registerMessageMove };
