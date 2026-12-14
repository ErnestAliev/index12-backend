'use strict';
const { GUID, ZERO } = require('./purchase-domain.cjs');

const FLOWS = {
  incoming: ['Document_СчетНаОплатуПоставщика', 'Document_СчетФактураПолученный', 'Document_ПоступлениеТоваровУслуг'],
  outgoing: ['Document_СчетНаОплатуПокупателю', 'Document_СчетФактураВыданный', 'Document_РеализацияТоваровУслуг', 'Document_АктОбОказанииПроизводственныхУслуг', 'Document_РеализацияУслугПоПереработке'],
};
const EXTRA_FIELDS = ['ДоговорКонтрагента_Key', 'ДоговорПоставки_Key', 'ДоговорПоставкиНомер', 'ДоговорПоставкиДата', 'ДополнительныеСведения', 'ДатаОборота', 'ДатаСовершенияОборотаПоРеализации', 'Валюта_Key', 'ВалютаКод'];
const ESF_FIELDS = ['Вид', 'Состояние', 'ПользовательскийСтатус', 'СвязанныйЭСФДата', 'СвязанныйЭСФНомер', 'СвязанныйЭСФРегистрационныйНомер',
  'ГрузоотправительИдентификатор', 'ГрузоотправительНаименование', 'АдресОтправки', 'ГрузополучательИдентификатор', 'ГрузополучательНаименование', 'АдресДоставки',
  'ДоговорПоставкиУсловияОплаты', 'ДоговорПоставкиУсловияПоставки', 'ДоговорПоставкиСпособОтправления', 'СпособОтправленияПоКлассификатору',
  'ДокументПодтверждающийПоставкуНомер', 'ДокументПодтверждающийПоставкуДата', 'ДокументПодтверждающийПоставкуАВРНомер', 'ДокументПодтверждающийПоставкуАВРДата',
  'ГосучреждениеИИК', 'ГосучреждениеБИК', 'ГосучреждениеКодТоваров', 'ГосучреждениеНазначениеПлатежа', 'ПунктНазначения', 'СпособРасчета', 'Поставщики', 'Товары'];
const text = value => value == null ? '' : String(value);
const validRef = value => GUID.test(value || '') && value !== ZERO;
const date = value => value && !String(value).startsWith('0001-') ? String(value) : '';

function direction(collection, value) {
  for (const [flow, collections] of Object.entries(FLOWS)) if (collections.includes(collection)) return flow;
  if (/^Входящ|^incoming$/i.test(text(value))) return 'incoming';
  if (/^Исходящ|^outgoing$/i.test(text(value))) return 'outgoing';
  return '';
}
function directionFilter(flow) {
  if (!FLOWS[flow]) return {};
  // Include older indexed records without requiring a full rescan first.
  return { $or: [{ flow }, { collection: { $in: FLOWS[flow] } }, {
    collection: { $nin: Object.values(FLOWS).flat() }, direction: { $regex: flow === 'incoming' ? '^Входящ|^incoming$' : '^Исходящ|^outgoing$', $options: 'i' },
  }] };
}
function contractReference(schema, row) {
  for (const field of ['ДоговорПоставки', 'ДоговорКонтрагента']) {
    const ref = row[`${field}_Key`], target = schema.navigation?.find(nav => nav.name === field)?.target;
    if (validRef(ref) && target?.startsWith('Catalog_')) return { ref, target };
  }
  return null;
}
async function loadContracts(client, sets, schema, rows, cache) {
  const targets = new Map();
  for (const row of rows) {
    const link = contractReference(schema, row);
    if (!link || cache.has(`${link.target}:${link.ref}`)) continue;
    if (!targets.has(link.target)) targets.set(link.target, new Set());
    targets.get(link.target).add(link.ref);
  }
  for (const [collection, references] of targets) {
    const catalog = sets.find(set => set.name === collection && set.keys.length === 1 && set.keys[0] === 'Ref_Key');
    if (!catalog) continue;
    const fields = ['Ref_Key', 'Description', 'НомерДоговора', 'ДатаДоговора'].filter(field => catalog.properties.some(p => p.name === field));
    const ids = [...references];
    for (let i = 0; i < ids.length; i += 40) {
      const batch = ids.slice(i, i + 40);
      const result = await client.query({ collection, top: 40, filter: batch.map(id => `Ref_Key eq guid'${id}'`).join(' or '), select: fields.join(',') });
      for (const ref of batch) cache.set(`${collection}:${ref}`, {});
      for (const row of result.rows) cache.set(`${collection}:${row.Ref_Key}`, row);
    }
  }
}
function documentExtras(schema, row, contracts) {
  const link = contractReference(schema, row), contract = link && contracts.get(`${link.target}:${link.ref}`);
  return {
    flow: direction(schema.name, row.Направление), contractRef: link?.ref || null,
    contractNumber: text(row.ДоговорПоставкиНомер).trim() || text(contract?.НомерДоговора),
    contractDate: date(row.ДоговорПоставкиДата) || date(contract?.ДатаДоговора), contractName: text(contract?.Description),
    additionalInformation: text(row.ДополнительныеСведения), turnoverDate: date(row.ДатаОборота) || date(row.ДатаСовершенияОборотаПоРеализации),
  };
}

// Only named business fields are returned; signatures, file storage and internal references are excluded.
function esfDetails(row) {
  const fields = definitions => definitions.flatMap(([label, key, kind]) => {
    const value = kind === 'date' ? date(row[key]) : text(row[key]);
    return value ? [{ label, value, kind: kind || 'text' }] : [];
  });
  const shipping = fields([
    ['Грузоотправитель', 'ГрузоотправительНаименование'], ['БИН/ИИН отправителя', 'ГрузоотправительИдентификатор'], ['Адрес отправки', 'АдресОтправки'],
    ['Грузополучатель', 'ГрузополучательНаименование'], ['БИН/ИИН грузополучателя', 'ГрузополучательИдентификатор'], ['Адрес доставки', 'АдресДоставки'],
  ]);
  const supply = fields([
    ['Условия оплаты', 'ДоговорПоставкиУсловияОплаты'], ['Условия поставки', 'ДоговорПоставкиУсловияПоставки'],
    ['Способ отправления', 'ДоговорПоставкиСпособОтправления'], ['Пункт назначения', 'ПунктНазначения'], ['Способ расчёта', 'СпособРасчета'],
    ['Документ поставки №', 'ДокументПодтверждающийПоставкуНомер'], ['Дата документа поставки', 'ДокументПодтверждающийПоставкуДата', 'date'],
    ['АВР №', 'ДокументПодтверждающийПоставкуАВРНомер'], ['Дата АВР', 'ДокументПодтверждающийПоставкуАВРДата', 'date'],
  ]);
  const government = fields([['ИИК', 'ГосучреждениеИИК'], ['БИК', 'ГосучреждениеБИК'], ['Код товаров', 'ГосучреждениеКодТоваров'], ['Назначение платежа', 'ГосучреждениеНазначениеПлатежа']]);
  const related = fields([['Связанный ЭСФ №', 'СвязанныйЭСФНомер'], ['Дата связанного ЭСФ', 'СвязанныйЭСФДата', 'date'], ['Регистрация связанного ЭСФ', 'СвязанныйЭСФРегистрационныйНомер']]);
  return {
    kind: text(row.Вид), state: text(row.Состояние), userStatus: text(row.ПользовательскийСтатус), shipping, supply, government, related,
    suppliers: (Array.isArray(row.Поставщики) ? row.Поставщики : []).map(supplier => ({
      name: text(supplier.ПоставщикНаименование), taxId: text(supplier.ПоставщикИдентификатор), address: text(supplier.Адрес),
      vatSeries: text(supplier.СерияСвидетельстваПоНДС), vatNumber: text(supplier.НомерСвидетельстваПоНДС),
      iban: text(supplier.ИИК), bic: text(supplier.БИК), bank: text(supplier.НаименованиеБанка), additionalInformation: text(supplier.ДополнительныеСведения),
    })),
    items: (Array.isArray(row.Товары) ? row.Товары : []).map(item => ({
      name: text(item.ТоварНаименование), unit: text(item.ЕдиницаИзмеренияНаименование || item.ЕдиницаИзмеренияКод),
      quantity: item.Количество ?? null, price: item.Цена ?? null, net: item.СуммаБезНалогов ?? null, vatRate: item.БезНДС ? 'Без НДС' : item.СтавкаНДСЧисло == null ? '' : `${item.СтавкаНДСЧисло}%`,
      vat: item.СуммаНДС ?? null, total: item.Сумма ?? null, additionalInformation: text(item.ДополнительныеДанные),
    })),
  };
}
module.exports = { EXTRA_FIELDS, ESF_FIELDS, direction, directionFilter, loadContracts, documentExtras, esfDetails };
