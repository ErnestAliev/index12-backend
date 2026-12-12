'use strict';
const { legacyOwnershipFields } = require('../utils/walletSemantics.cjs');
// Resumable retirement: archive the original row and detach it in ONE transaction.
// No IDs, monetary amounts, dates, routing wallets, tasks or files are rewritten.
async function retireWalletOwnership(connection) {
  const db = connection.db, archive = db.collection('retiredWalletOwnership');
  const session = connection.getClient().startSession();
  const counts = { accounts:0, events:0 };
  try {
    for (const source of ['accounts','events']) {
      const fields = source === 'accounts' ? ['companyId','individualId'] : legacyOwnershipFields;
      const query = { $or:fields.map(field=>({[field]:{$exists:true}})) };
      for (;;) {
        const candidates = await db.collection(source).find(query,{projection:{_id:1}}).limit(100).toArray();
        if (!candidates.length) break;
        let migrated = 0;
        await session.withTransaction(async () => {
          migrated = 0;
          for (const candidate of candidates) {
            const row = await db.collection(source).findOne({_id:candidate._id,...query},{session});
            if (!row) continue;
            const id = source+':'+row._id, at = new Date();
            await archive.updateOne({_id:id},{$setOnInsert:{source,sourceId:row._id,userId:row.userId,workspaceId:row.workspaceId,before:row,archivedAt:at,migration:'wallets-without-owners-v1'}},{session,upsert:true});
            const set = {};
            if (source === 'accounts' && row.taxRegime == null) {
              const directory = row.companyId ? 'companies' : row.individualId ? 'individuals' : null;
              const profile = directory ? await db.collection(directory).findOne({_id:row.companyId || row.individualId,userId:row.userId},{session,projection:{taxRegime:1,taxPercent:1}}) : null;
              if (profile) { set.taxRegime=profile.taxRegime || 'none'; set.taxPercent=row.taxPercent ?? profile.taxPercent ?? 0; }
            }
            if (source === 'events' && row.companyId && row.type !== 'transfer' && !row.isTransfer && !row.documentCompanyId) set.documentCompanyId=row.companyId;
            await db.collection(source).updateOne({_id:row._id},{ $unset:Object.fromEntries(fields.map(field=>[field,''])), ...(Object.keys(set).length ? {$set:set} : {}), $inc:{syncVersion:1} },{session});
            migrated++;
          }
        });
        counts[source]+=migrated;
      }
    }
    return counts;
  } finally { await session.endSession(); }
}
module.exports = { retireWalletOwnership };
