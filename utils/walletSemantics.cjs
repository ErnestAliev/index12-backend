"use strict";
// Keep legacy stored references for historical documents, but never create or
// resolve wallet ownership. Wallet and document organization are independent.
const legacyOwnershipFields = ['companyId', 'individualId', 'fromCompanyId', 'toCompanyId', 'fromIndividualId', 'toIndividualId'];
function walletInput(input) {
  const data = { ...input };
  for (const field of legacyOwnershipFields) delete data[field];
  return data;
}
module.exports = { walletInput, legacyOwnershipFields };
