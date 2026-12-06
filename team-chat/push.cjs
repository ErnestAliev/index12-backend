"use strict";
const { createHash, randomUUID } = require("node:crypto");
const webpush = require("web-push");
const { subscriptionInput } = require("../business/reminders.cjs");
const { fail } = require("./domain.cjs");
const { deadlineAt } = require('./deadlines.cjs');
const hash = (s) => createHash("sha256").update(s).digest("hex");
function pushKeys(env) {
  const team =
    env.TEAM_CHAT_VAPID_PUBLIC_KEY || env.TEAM_CHAT_VAPID_PRIVATE_KEY;
  return {
    publicKey: team
      ? env.TEAM_CHAT_VAPID_PUBLIC_KEY
      : env.CALENDAR_VAPID_PUBLIC_KEY,
    privateKey: team
      ? env.TEAM_CHAT_VAPID_PRIVATE_KEY
      : env.CALENDAR_VAPID_PRIVATE_KEY,
  };
}
function createChatPush({
  coll,
  Workspace,
  User,
  env = process.env,
  frontendUrl,
  send = webpush.sendNotification,
}) {
  const keys = pushKeys(env),
    configured = !!(keys.publicKey && keys.privateKey);
  const { INTERVAL, key: attentionKey } = require('./attention.cjs');
  const attention = require('./attention.cjs').createAttention({ coll, Workspace, User });
  const releases=require('./releases.cjs').createReleaseNotifier({coll,enqueue,frontendUrl});
  let indexes,
    running = false,
    scanning = false,
    scanningAttention = false,
    scanningSources = false,
    timer;
  const ready = () =>
    (indexes ||= Promise.all([
      coll("PushJobs").createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
      coll("PushJobs").createIndex({ done: 1, nextAt: 1 }),
      coll("PushSubscriptions").createIndex({ workspaceId: 1, actorId: 1 }),
      attention.ready(),
      coll('Tasks').createIndex({ deadlineAt: 1, status: 1 }),
    ]).catch((e) => {
      indexes = null;
      throw e;
    }));
  async function permitted(target, pending = false) {
    const workspace = await Workspace.findById(target.workspaceId).lean();
    if (!workspace) return false;
    if (target.actorId === "owner:" + workspace.userId) return true;
    return !!(await coll("Members").findOne({
      _id: target.actorId,
      workspaceId: target.workspaceId,
      status: { $in: pending ? ["pending", "active"] : ["active"] },
    }));
  }
  async function drain() {
    if (!configured || running) return;
    running = true;
    try {
      await ready();
      // Leases allow another process to retry after a restart without a parallel send.
      for (let i = 0; i < 100; i++) {
        const now = new Date(),
          lease = randomUUID();
        const job = await coll("PushJobs").findOneAndUpdate(
          {
            done: false,
            nextAt: { $lte: now },
            expiresAt: { $gt: now },
            $or: [
              { leaseUntil: { $exists: false } },
              { leaseUntil: { $lte: now } },
            ],
          },
          { $set: { lease, leaseUntil: new Date(Date.now() + 60000) } },
          { returnDocument: "after", sort: { nextAt: 1 } },
        );
        if (!job) break;
        let target = await coll("PushSubscriptions").findOne({
          _id: job.subscriptionId,
        });
        let deviceLease = false;
        try {
          let outcome = 'skipped', skipReason = 'subscription_missing', acceptedStatus;
          if (
            target &&
            target.actorId === job.actorId &&
            target.workspaceId === job.workspaceId
          ) {
            let relevant = true, reminderPayload;
            if (job.attentionIds?.length) {
              relevant = false;
              const unread = [], currentRole = await attention.role(job.workspaceId, job.actorId);
              for (const item of await coll('PushAttention').find({ _id: { $in: job.attentionIds }, workspaceId: job.workspaceId, actorId: job.actorId }).toArray()) if (await attention.pending(item, currentRole)) unread.push(item);
              relevant = unread.length > 0;
              if (relevant && job.reminderAt) {
                const distinct = [...new Map(unread.map(item => [item.sourceType + ':' + item.sourceId, item])).values()];
                reminderPayload = { taskId: distinct[0].taskId, messageId: distinct[0].messageId, title: distinct.length === 1 ? 'INDEX12 · Не прочитано' : 'INDEX12 · Не прочитано: ' + distinct.length, body: String(distinct.length === 1 ? distinct[0].body : distinct.length + ' записей требуют внимания. ' + distinct[0].body).slice(0, 180) };
              }
              if (relevant && job.reminderAt) {
                const state = await coll('PushReminderState').findOne({ _id: attentionKey(job.workspaceId, job.actorId) });
                if (state?.lastInitialAt > job.reminderAt) relevant = false;
              }
            }
            const deadlineTask = job.deadline ? await coll('Tasks').findOne({ _id: job.deadline.taskId, workspaceId: job.workspaceId, status: { $ne: 'done' }, deletedAt: { $exists: false }, deadlineAt: { $lte: new Date() }, deadlineActorId: job.actorId, deadlineRevision: job.deadline.revision }) : null;
            if (relevant && (!job.deadline || deadlineTask) && (!job.payload.releaseVersion || target.clientVersion !== job.payload.releaseVersion) && await permitted(target, job.allowPending) && await require('./project-access.cjs').actorCanReadTask(coll, job.workspaceId, job.actorId, reminderPayload?.taskId || job.payload.taskId, reminderPayload?.messageId || job.payload.messageId)) {
              if (job.attentionIds?.length) {
                const claimed = await coll('PushSubscriptions').findOneAndUpdate({ _id: target._id, actorId: job.actorId, workspaceId: job.workspaceId, $or: [{ attentionLeaseUntil: { $exists: false } }, { attentionLeaseUntil: { $lte: new Date() } }] }, { $set: { attentionLease: lease, attentionLeaseUntil: new Date(Date.now() + 60000) } }, { returnDocument: 'after' });
                if (!claimed) {
                  await coll('PushJobs').updateOne({ _id: job._id, lease }, { $set: { nextAt: new Date(Date.now() + 5000) }, $unset: { leaseUntil: '' } });
                  continue;
                }
                target = claimed; deviceLease = true;
                const earliest = target.lastAttentionAcceptedAt ? new Date(target.lastAttentionAcceptedAt.getTime() + INTERVAL) : null;
                if (job.reminderAt && earliest && earliest > new Date()) {
                  await coll('PushJobs').updateOne({ _id: job._id, lease }, { $set: { nextAt: earliest }, $unset: { leaseUntil: '' } });
                  continue;
                }
              }
              const response = await send(
                target.subscription,
                JSON.stringify({
                  ...job.payload,
                  ...reminderPayload,
                  url: target.url,
                  workspaceId: target.workspaceId,
                }),
                {
                  vapidDetails: { subject: "https://index12.com", ...keys },
                  TTL: job.attentionIds?.length ? INTERVAL / 1000 : 3600,
                  ...(job.attentionIds?.length ? { headers: { Topic: attentionKey(job.workspaceId, job.actorId).slice(0, 32) } } : {}),
                  timeout: 10000,
                },
              );
              outcome = 'accepted';
              skipReason = null;
              acceptedStatus = response?.statusCode || null;
              await coll('PushSubscriptions').updateOne(
                { _id: target._id, actorId: target.actorId, workspaceId: target.workspaceId },
                { $set: { lastAcceptedAt: new Date(), ...(job.attentionIds?.length ? { lastAttentionAcceptedAt: new Date() } : {}) }, $unset: { lastErrorCode: '', lastErrorAt: '' } },
              );
            } else {
              skipReason = 'event_obsolete_or_access_closed';
              if (!(await permitted(target, true)))
                await coll("PushSubscriptions").deleteOne({ _id: target._id, actorId: target.actorId, workspaceId: target.workspaceId });
            }
          }
          await coll("PushJobs").updateOne(
            { _id: job._id, lease },
            {
              $set: { done: true, outcome, ...(outcome==='accepted'?{sentAt:new Date(),acceptedStatus}:{skipReason}) },
              $unset: { leaseUntil: "" },
            },
          );
        } catch (e) {
          const errorCode=Number.isInteger(e.statusCode)?e.statusCode:(e.code==='ETIMEDOUT'?'timeout':'transport_error');
          await coll('PushSubscriptions').updateOne({_id:job.subscriptionId,actorId:job.actorId,workspaceId:job.workspaceId},{$set:{lastErrorCode:errorCode,lastErrorAt:new Date()}});
          if ([404, 410].includes(e.statusCode)) {
            await coll("PushSubscriptions").deleteOne({
              _id: job.subscriptionId, actorId: job.actorId, workspaceId: job.workspaceId,
            });
            await coll("PushJobs").updateOne(
              { _id: job._id, lease },
              { $set: { done: true, outcome:"expired_subscription", lastErrorCode:errorCode }, $unset: { leaseUntil: "" } },
            );
          } else
            await coll("PushJobs").updateOne(
              { _id: job._id, lease },
              {
                $inc: { attempts: 1 },
                $set: {
                  outcome:"retrying",lastErrorCode:errorCode,lastErrorAt:new Date(),
                  nextAt: new Date(
                    Date.now() +
                      Math.min(
                        300000,
                        5000 * 2 ** Math.min(job.attempts || 0, 6),
                      ),
                  ),
                },
                $unset: { leaseUntil: "" },
              },
            );
        } finally {
          if (deviceLease) await coll('PushSubscriptions').updateOne({ _id: job.subscriptionId, actorId: job.actorId, workspaceId: job.workspaceId, attentionLease: lease }, { $unset: { attentionLease: '', attentionLeaseUntil: '' } });
        }
      }
    } finally {
      running = false;
    }
  }
  async function scanDeadlines(now = new Date()) {
    if (!configured || scanning) return;
    scanning = true;
    try {
      await ready();
      // Only untouched legacy tasks have a known setter: their original author.
      for await (const task of coll('Tasks').find({ version: 0, deadlineAt: { $exists: false }, dueDate: { $type: 'string' }, dueTime: { $type: 'string' }, timing: { $ne: 'none' }, status: { $ne: 'done' }, deletedAt: { $exists: false } }).limit(100)) {
        const at = deadlineAt(task);
        if (at) await coll('Tasks').updateOne({ _id: task._id, version: task.version, deadlineAt: { $exists: false } }, { $set: { deadlineAt: at, deadlineActorId: task.creatorId, deadlineRevision: 0 } });
      }
      for await (const task of coll('Tasks').find({ deadlineAt: { $lte: now }, status: { $ne: 'done' }, deletedAt: { $exists: false } })) {
        const revision = task.deadlineRevision || 0;
        if (!task.deadlineActorId || task.deadlineNotifiedRevision === revision) continue;
        const count = await enqueue({ workspaceId: task.workspaceId, actorId: 'deadline-scheduler', onlyActor: task.deadlineActorId, key: 'deadline:' + task._id + ':' + revision, title: 'Chat · Задача просрочена', body: task.description, taskId: task._id, deadline: { taskId: task._id, revision } });
        if (count) await coll('Tasks').updateOne({ _id: task._id, deadlineRevision: revision, deadlineAt: task.deadlineAt }, { $set: { deadlineNotifiedRevision: revision } });
      }
    } finally { scanning = false; }
  }
  // Recover unread mentions/approvals written before this release or a queue outage.
  async function scanAttentionSources() {
    if (!configured || scanningSources) return;
    scanningSources = true;
    try {
      await ready();
      for await (const row of coll('Messages').find({ deletedAt: { $exists: false }, $or: [{ 'mentions.0': { $exists: true } }, { 'approvalRequest.recipients.state': 'pending' }], $expr: { $ne: [{ $ifNull: ['$attentionIndexedVersion', -1] }, { $ifNull: ['$contentVersion', 0] }] } }).limit(100)) {
        const recipients = row.approvalRequest?.recipients.filter(person => person.state === 'pending').map(person => person.actorId) || [];
        for (const actorId of new Set([...recipients, ...(row.mentions || []).map(person => person.actorId)])) await attention.track({
          workspaceId: row.workspaceId, actorId: row.authorId, title: row.authorName + ' · Требует внимания', body: row.text || 'Запись в рабочем чате', taskId: row.taskId, messageId: row._id,
          attention: { type: 'message', id: row._id, revision: row.contentVersion || 0, kind: recipients.includes(actorId) ? 'approval' : 'mention', actorIds: [actorId] },
        });
        await coll('Messages').updateOne({ _id: row._id, workspaceId: row.workspaceId, ...(row.contentVersion ? { contentVersion: row.contentVersion } : { $or: [{ contentVersion: 0 }, { contentVersion: { $exists: false } }] }) }, { $set: { attentionIndexedVersion: row.contentVersion || 0 } });
      }
    } finally { scanningSources = false; }
  }
  async function scanAttention(now = new Date()) {
    if (!configured || scanningAttention) return;
    scanningAttention = true;
    try {
      await ready();
      for (let i = 0; i < 100; i++) {
        const lease = randomUUID();
        const state = await coll('PushReminderState').findOneAndUpdate({ active: true, nextAt: { $lte: now }, $or: [{ leaseUntil: { $exists: false } }, { leaseUntil: { $lte: now } }] }, { $set: { lease, leaseUntil: new Date(Date.now() + 60000) } }, { returnDocument: 'after', sort: { nextAt: 1 } });
        if (!state) break;
        try {
          const pending = [], currentRole = await attention.role(state.workspaceId, state.actorId);
          for (const item of await coll('PushAttention').find({ workspaceId: state.workspaceId, actorId: state.actorId, open: true }).toArray()) {
            if (await attention.pending(item, currentRole)) pending.push(item);
            else await coll('PushAttention').updateOne({ _id: item._id, open: true }, { $set: { open: false, closedAt: now, expiresAt: new Date(now.getTime() + 30 * 86400000) } });
          }
          if (!pending.length) {
            await coll('PushReminderState').updateOne({ _id: state._id, lease, nextAt: state.nextAt }, { $set: { active: false } });
          } else {
            const distinct = [...new Map(pending.map(item => [item.sourceType + ':' + item.sourceId, item])).values()];
            const item = distinct[0];
            await enqueue({ workspaceId: state.workspaceId, actorId: 'attention-reminder', onlyActor: state.actorId,
              key: 'attention-reminder:' + state._id + ':' + state.sequence,
              title: distinct.length === 1 ? 'INDEX12 · Не прочитано' : 'INDEX12 · Не прочитано: ' + distinct.length,
              body: distinct.length === 1 ? item.body : distinct.length + ' записей требуют внимания. ' + item.body,
              taskId: item.taskId, messageId: item.messageId,
              attentionIds: pending.map(item => item._id), reminderAt: now,
            });
            await coll('PushReminderState').updateOne({ _id: state._id, lease }, { $inc: { sequence: 1 } });
          }
          await coll('PushReminderState').updateOne({ _id: state._id, lease }, { $max: { nextAt: new Date(now.getTime() + INTERVAL) }, $unset: { lease: '', leaseUntil: '' } });
        } catch (error) {
          await coll('PushReminderState').updateOne({ _id: state._id, lease }, { $unset: { lease: '', leaseUntil: '' } });
          throw error;
        }
      }
    } finally { scanningAttention = false; }
  }
  const kick = () => {
    void drain().catch(() =>
      console.error("[Team chat] Push queue unavailable"),
    );
  };
  function start() {
    if (!configured || timer) return;
    const tick = () => { kick(); void scanAttentionSources().catch(() => console.error('[Team chat] Attention recovery unavailable')); void scanAttention().catch(() => console.error('[Team chat] Attention scan unavailable')); void scanDeadlines().catch(() => console.error('[Team chat] Deadline scan unavailable')); void releases.scan().catch(()=>console.error('[Team chat] Release scan unavailable')); };
    timer = setInterval(tick, 15000);
    timer.unref();
    tick();
  }
  async function enqueue({
    workspaceId,
    actorId,
    key,
    title,
    body,
    onlyActor,
    onlyActors,
    mentionActorIds,
    mentionTitle,
    allowPending = false,
    testId,
    taskId,
    messageId,
    releaseVersion,
    deadline,
    attention: attentionEvent,
    attentionIds,
    reminderAt,
  }) {
    if (!configured) return 0;
    await ready();
    const tracked = await attention.track({ workspaceId, actorId, title, body, taskId, messageId, mentionActorIds, mentionTitle, attention: attentionEvent });
    const targets = await coll("PushSubscriptions")
      .find({ workspaceId, actorId: onlyActor || (Array.isArray(onlyActors)?{$in:[...new Set(onlyActors)].filter(id=>id!==actorId)}:{ $ne: actorId }),...(releaseVersion?{clientVersion:{$ne:releaseVersion}}:{}) })
      .toArray();
    for (const target of targets) {
      if (!await require('./project-access.cjs').actorCanReadTask(coll, workspaceId, target.actorId, taskId, messageId)) continue;
      const id = hash(target._id + ":" + key);
      const related = attentionIds || (tracked.has(target.actorId) ? [tracked.get(target.actorId)] : []);
      await coll("PushJobs").updateOne(
        { _id: id },
        {
          $setOnInsert: {
            subscriptionId: target._id,
            workspaceId,
            actorId: target.actorId,
            payload: {
              title: String(mentionActorIds?.includes(target.actorId)?mentionTitle||"Вас упомянули":title || "Chat").slice(0, 100),
              body: String(body || "Новое событие в чате").slice(0, 180),
              tag: "team-" + hash(related.length ? workspaceId + ":" + target.actorId + ":attention" : key).slice(0, 24),
              ...(related.length ? { attention: true } : {}),
              testId,
              taskId,
              messageId,
              ...(releaseVersion?{releaseVersion}:{}),
            },
            ...(related.length ? { attentionIds: related, ...(reminderAt ? { reminderAt } : {}) } : {}),
            allowPending,
            ...(deadline ? { deadline } : {}),
            done: false,
            attempts: 0,
            nextAt: new Date(),
            expiresAt: new Date(Date.now() + (related.length ? INTERVAL : 86400000)),
          },
        },
        { upsert: true },
      );
    }
    kick();
    return targets.length;
  }
  function register(router, { wrap, invitation }) {
    router.get(
      "/push/subscriptions/status",
      wrap(async (req, res) => {
        const endpoint = req.query.endpoint;
        if (typeof endpoint !== "string" || endpoint.length > 4096)
          fail("Укажите подписку устройства");
        const row = await coll("PushSubscriptions").findOne({
          _id: hash(endpoint),
          actorId: req.team.actorId,
          workspaceId: req.team.workspaceId,
        });
        res.json({ enabled: configured && !!row, configured, ...(row?{lastAcceptedAt:row.lastAcceptedAt||null,lastErrorCode:row.lastErrorCode||null,lastErrorAt:row.lastErrorAt||null}:{}) });
      }),
    );
    router.get("/push/key", (_req, res) =>
      res.json({ configured, publicKey: configured ? keys.publicKey : null }),
    );
    router.post(
      "/push/subscriptions",
      wrap(async (req, res) => {
        if (!configured)
          fail("Уведомления чата пока не настроены на сервере", 503);
        if(req.body.actorId!==undefined&&req.body.actorId!==req.team.actorId||req.body.workspaceId!==undefined&&req.body.workspaceId!==req.team.workspaceId)fail('Учётная запись чата изменилась. Откройте чат заново',409);
        const token = req.body.token;
        let url;
        if (token === undefined && req.team.owner) {
          url = "/?teamChat=" + req.team.workspaceId;
        } else {
          if (
            typeof token !== "string" ||
            !/^[A-Za-z0-9_-]{20,100}$/.test(token)
          )
            fail("Некорректное приглашение");
          const invite = await invitation(token);
          if (invite.workspaceId !== req.team.workspaceId)
            fail("Приглашение другого чата", 403);
          url = "/team/" + token;
        }
        const subscription = subscriptionInput(req.body.subscription || {});
        // One endpoint represents one device. Rebinding after login prevents another account's notifications.
        const _id = hash(subscription.endpoint);
        await coll("PushSubscriptions").updateOne(
          { _id },
          {
            $set: {
              workspaceId: req.team.workspaceId,
              actorId: req.team.actorId,
              subscription,
              url,
              ...(/^[a-f\d]{40}$/i.test(req.body.clientVersion||'')?{clientVersion:req.body.clientVersion.toLowerCase()}:{}),
              updatedAt: new Date(),
            },
          },
          { upsert: true },
        );
        start();
        // A newly bound owner/device may have missed the original release campaign.
        const latest = await coll('Releases').find({ announcedAt: { $exists: true } }).sort({ builtAt: -1 }).limit(1).toArray();
        if (latest[0] && latest[0].version !== req.body.clientVersion) await enqueue({ workspaceId: req.team.workspaceId, actorId: 'system-updates', onlyActor: req.team.actorId, key: 'release:' + latest[0].version, title: 'INDEX12 обновлён', body: 'Доступны обновления. Нажмите «Обновить».', releaseVersion: latest[0].version });
        res.json({ enabled: true });
      }),
    );
    router.delete(
      "/push/subscriptions",
      wrap(async (req, res) => {
        const endpoint = req.body.endpoint;
        if (typeof endpoint !== "string" || endpoint.length > 4096)
          fail("Укажите подписку устройства");
        await coll("PushSubscriptions").deleteOne({
          _id: hash(endpoint),
          actorId: req.team.actorId,
          workspaceId: req.team.workspaceId,
        });
        res.json({ enabled: false });
      }),
    );
    router.post(
      "/push/test",
      wrap(async (req, res) => {
        if (!configured)
          fail("Уведомления чата пока не настроены на сервере", 503);
        const target = await coll("PushSubscriptions").findOne({
          _id: hash(String(req.body.endpoint)),
          actorId: req.team.actorId,
          workspaceId: req.team.workspaceId,
        });
        if (!target)
          fail("Сначала включите уведомления на этом устройстве", 404);
        // Rate limit per device. Testing never sends to the other staff devices.
        const claim = await coll("PushSubscriptions").updateOne(
          {
            _id: target._id,
            $or: [
              { testedAt: { $exists: false } },
              { testedAt: { $lt: new Date(Date.now() - 10000) } },
            ],
          },
          { $set: { testedAt: new Date() } },
        );
        if (!claim.modifiedCount)
          fail("Повторите проверку через 10 секунд", 429);
        const testId = randomUUID();
        try {
          await send(
            target.subscription,
            JSON.stringify({
              title: "Chat",
              body: "Уведомления чата работают",
              url: target.url,
              workspaceId: target.workspaceId,
              testId,
              tag: "team-push-test",
            }),
            {
              vapidDetails: { subject: "https://index12.com", ...keys },
              TTL: 60,
              timeout: 10000,
            },
          );
        } catch (error) {
          if ([404, 410].includes(error.statusCode)) {
            await coll("PushSubscriptions").deleteOne({ _id: target._id });
            fail(
              "Подписка устройства устарела. Включите уведомления повторно",
              410,
            );
          }
          fail("Не удалось отправить проверку. Повторите позже", 503);
        }
        res.json({ accepted: true, testId });
      }),
    );
  }
  return { attention, start, enqueue, register, drain, scanDeadlines, scanAttention, scanAttentionSources, stop: () => clearInterval(timer) };
}
module.exports = { createChatPush, pushKeys };
