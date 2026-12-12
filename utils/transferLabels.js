const { isSystemWithdrawal } = require('./transferSemantics');
// Display the original wallet route independently of legal-entity records.
const entityId = value => {
  if (!value) return '';
  if (typeof value.toHexString === 'function') return value.toHexString();
  return typeof value === 'object' ? String(value._id || value.id || '') : String(value);
};
const lookup = (list, value) => {
  const id = entityId(value);
  if (!id) return null;
  return list instanceof Map ? list.get(id) : (list || []).find(item => entityId(item) === id);
};
const entityName = (value, list) => lookup(list, value)?.name || (typeof value === 'object' ? value?.name : '') || '';

function transferLabels(operation = {}, directories = {}) {
  const op = operation || {};
  const { accounts = [] } = directories;
  const outside = op.isOutOfSystemTransfer === true || isSystemWithdrawal(op);
  const side = prefix => {
    const isFrom = prefix === 'from';
    const accountRef = op[`${prefix}AccountId`] || op[`${prefix}Account`] || (isFrom ? op.accountId : null);
    const account = lookup(accounts, accountRef) || (typeof accountRef === 'object' ? accountRef : {});
    const accountName = entityName(accountRef, accounts) || op[`${prefix}AccountName`] || op[`${prefix}AccName`] || (isFrom ? op.accountName : '') || '';
    const isOutside = !isFrom && outside;
    const name = accountName || (isOutside ? op.withdrawalRecipient || op.destination || 'Вне системы' : 'Кошелёк не указан');
    const label = `${name}${isOutside && name !== 'Вне системы' ? ' · вне системы' : ''}`;
    return { accountName:name, label };
  };
  const from = side('from'), to = side('to');
  return { fromAccName: from.accountName, toAccName: to.accountName,
    fromLabel: from.label, toLabel: to.label, routeLabel: `${from.label} → ${to.label}` };
}

module.exports = { transferLabels };
