'use strict';
const { createHash, randomUUID } = require('node:crypto');
const { z } = require('zod');
const { ReadClient } = require('./read-client.cjs');
const { fault, ZERO, cents } = require('./purchase-domain.cjs');
const { dateOnly, publicTask } = require('../task-domain.cjs');
const { digest } = require('../../codex/executionStore.cjs');
const { validateCustomerInvoice, validateObjectData } = require('./object-data.cjs');
const { waitingFollowup, accountingPaidFollowup } = require('./invoice-followup.cjs');
const {prepareWorkflow,materializeWorkflow,paymentData,localTimestamp}=require('./invoice-workflow.cjs');
const { scopeQuery } = require('../../mcp/finance.cjs');
const { fileMeta, fileBuffer } = require('../../codex/files.cjs');
const { lookupRegistry } = require('../providers.cjs');
const { normalizeInvoiceVat } = require('./invoice-vat.cjs');
const {invoiceDifferences,existingExpense}=require('./invoice-reuse.cjs');
const {requestProgress}=require('../../codex/progress.cjs');
const DIRECTIONS = {supplier:'Document_СчетНаОплатуПоставщика',customer:'Document_СчетНаОплатуПокупателю'};
const literal = value => `'${String(value).replace(/'/g,"''")}'`;
const day = z.string().refine(value => {try{return !!dateOnly(value);}catch{return false;}},'Дата YYYY-MM-DD');
const money = z.number().finite().min(0).max(1e12);
const partyInput = z.object({name:z.string().trim().min(1).max(200),taxId:z.string().regex(/^\d{12}$/),
  legalForm:z.enum(['ip','llp','person']).optional(),residenceCountryCode:z.string().regex(/^[A-Z]{2}$/).optional(),
  isIndividualEntrepreneur:z.boolean().optional(),kbe:z.string().regex(/^\d{2}$/).optional(),
  iban:z.string().regex(/^KZ[A-Z0-9]{18}$/).optional(),bic:z.string().regex(/^[A-Z0-9]{8,11}$/).optional()}).strict();
const prepareSchema = z.object({companyId:z.string().regex(/^[a-f\d]{24}$/i),direction:z.enum(['supplier','customer']),
  workflow:z.enum(['invoice_only','supplier_payment','customer_invoice']).optional().describe('supplier_payment — полная покупка с номенклатурой, «Без договора», оплаченной и проведённой платёжкой; customer_invoice — счёт покупателю с номенклатурой. invoice_only — прежний режим без поручения.'),
  payerIban:z.string().regex(/^KZ[A-Z0-9]{18}$/).optional().describe('Банковский счёт своей компании, соответствующий выбранному счёту INDEX12. Если не задан — основной банковский счёт организации 1С.'),
  expenseDate:day.optional().describe('Дата расхода INDEX12. Без значения — день подготовки в Asia/Almaty. Не меняет дату исходного счёта.'),
  paymentDate:day.optional().describe('Явно запрошенная дата исходящего платёжного поручения, например завтра. Без значения — день создания Asia/Almaty. date остаётся датой исходного счёта; повтор не меняет уже начатую платёжку.'),
  expenseAccountId:z.string().regex(/^[a-f\d]{24}$/i).optional(),existingOperationId:z.string().regex(/^[a-f\d]{24}$/i).optional(),
  projectId:z.string().regex(/^[a-f\d]{24}$/i).optional(),
  counterparty:partyInput,date:day.describe('Дата исходного счёта из извлечённого текста. Не дата оплаты: для поручения на другую дату используй paymentDate.'),number:z.string().trim().min(1).max(100).optional(),currency:z.enum(['KZT']).default('KZT'),
  knp:z.preprocess(value=>value===''?undefined:value,z.string().regex(/^\d{3}$/).optional()),contractRef:z.preprocess(value=>typeof value==='string'&&/^(?:без\s+договора)?$/iu.test(value.trim())?null:value,z.string().uuid().nullable().optional()),
  useVat:z.boolean().optional().describe('Для supplier обязательно из исходного счёта. Для customer без значения используется явная настройка vatPayer продавца в карточке компании INDEX12. taxPercent не является НДС.'),
  vatIncluded:z.boolean().optional().describe('true — НДС уже входит в цены/суммы строк, false — начисляется сверху. Без значения сервер сверит суммы строк с итогом.'),
  vatPercent:z.number().finite().min(0).max(100).optional().describe('Процент из счёта или явного подтверждения пользователя, например 16. Сервер сам найдёт GUID ставки 1С.'),
  vatAmount:money.optional().describe('Общая сумма НДС из счёта, например 14400 при итоге 104400. При одной строке сервер сопоставит её ставку и сумму НДС автоматически.'),
  amount:money.refine(value=>value>0),
  lines:z.array(z.object({description:z.string().trim().min(1).max(1000),quantity:z.number().finite().positive(),price:money,amount:money,
    vatRateRef:z.string().uuid().optional(),vatPercent:z.number().finite().min(0).max(100).optional(),vatAmount:money.optional(),itemRef:z.string().uuid().optional()}).strict()).min(1).max(100),
  sourceTaskId:z.string().uuid().optional(),pdfId:z.string().uuid().optional(),
  idempotencyKey:z.string().min(8).max(160)}).strict();
const normalizeName = name => name.normalize('NFKC').toLowerCase().replace(/^(ип|тоо)\s+/u,'').replace(/[^\p{L}\p{N}]/gu,'');
const stableUuid = input => { const hex=digest(input);return `${hex.slice(0,8)}-${hex.slice(8,12)}-4${hex.slice(13,16)}-a${hex.slice(17,20)}-${hex.slice(20,32)}`; };
function requireFields(schema,fields) {
  const properties = new Set(schema.properties.map(p=>p.name));
  for (const field of fields) if (!properties.has(field)) fault('INVOICE_TEMPLATE_CHANGED',`В опубликованной схеме ${schema.name} отсутствует ${field}. Нужен новый шаблон`,409);
}
async function loadTemplate(db,client,connectionKey,direction) {
  const collection = DIRECTIONS[direction], key=digest([connectionKey,direction,1]);
  const templates=db.collection('onecInvoiceTemplates'), previous=await templates.findOne({_id:key});
  if (previous && Date.now()-new Date(previous.checkedAt).getTime()<86400000) return previous;
  const names=[collection,`${collection}_Услуги`,'Catalog_Контрагенты','Catalog_Валюты','Catalog_БанковскиеСчета','Catalog_Банки','Catalog_КлассификаторСтранМира'];
  const schemas=await Promise.all(names.map(name=>client.schema(name)));
  requireFields(schemas[0],['Date','Контрагент_Key','ВалютаДокумента_Key','ДоговорКонтрагента_Key','СуммаДокумента','УчитыватьНДС','СуммаВключаетНДС','Услуги','КодНазначенияПлатежа','Комментарий']);
  requireFields(schemas[1],['Содержание','Количество','Цена','Сумма']);
  if(direction==='supplier')requireFields(schemas[0],['НомерВходящегоДокумента','ДатаВходящегоДокумента']);
  const taxFields=['ИдентификационныйКодЛичности','ИдентификационныйНомер'].filter(field=>schemas[2].properties.some(p=>p.name===field));
  if (taxFields.length!==1) fault('PARTY_TAX_FIELD_UNAVAILABLE','Схема не определяет однозначное поле БИН/ИИН контрагента',409);
  requireFields(schemas[2],['Ref_Key','Description','НаименованиеПолное','DeletionMark','ЮрФизЛицо','ИндивидуальныйПредпринимательАдвокатЧастныйНотариус','СтранаРезидентства_Key',taxFields[0]]);
  requireFields(schemas[3],['БуквенныйКод']);
  requireFields(schemas[4],['Owner','Owner_Type','НомерСчета','Банк_Key','ВалютаДенежныхСредств_Key']);
  requireFields(schemas[5],['БИК']);
  const row={_id:key,connectionKey,direction,collection,version:1,taxField:taxFields[0],schemas,
    schemaFingerprint:digest(schemas),transport:'OData JSON',checkedAt:new Date()};
  await templates.updateOne({_id:key},{$set:row},{upsert:true});return row;
}
async function resolveParty(client,template,party) {
  const select=`Ref_Key,Description,НаименованиеПолное,${template.taxField}`;
  const exact=await client.query({collection:'Catalog_Контрагенты',filter:`${template.taxField} eq ${literal(party.taxId)} and DeletionMark eq false and IsFolder eq false`,select,top:2,skip:0});
  const matches=exact.rows.filter(row=>String(row[template.taxField]||'').trim()===party.taxId);
  if(matches.length>1||matches.length&&exact.hasMore)fault('DUPLICATE_COUNTERPARTY','В 1С несколько контрагентов с этим БИН/ИИН',409);
  if(matches.length===1)return matches[0];
  // Read projected identities in pages: also catch an old card with no tax ID or
  // a different spelling/case before creating a new party. No guessed OData field.
  let found=null; const names=[];
  for(let skip=0;skip<=100000;skip+=200) {
    const result=await client.query({collection:'Catalog_Контрагенты',filter:'DeletionMark eq false and IsFolder eq false',
      select,orderBy:'Ref_Key',top:200,skip});
    for(const row of result.rows) {
      if(String(row[template.taxField]||'').trim()===party.taxId) {
        if(found && found.Ref_Key!==row.Ref_Key)fault('DUPLICATE_COUNTERPARTY','В 1С несколько контрагентов с этим БИН/ИИН',409);
        found=row;
      } else if([row.Description,row.НаименованиеПолное].some(name=>name && normalizeName(name)===normalizeName(party.name))) names.push(row);
    }
    if(!result.hasMore)break;
    if(skip===100000)fault('PARTY_SCAN_INCOMPLETE','Проверка дублей не завершена; контрагент не создавался',409);
  }
  if(!found && names.length===1 && !String(names[0][template.taxField]||'').trim())return {...names[0],identityIncomplete:true};
  if(!found && names.length)fault('COUNTERPARTY_IDENTITY_CONFLICT','Найдены неоднозначные карточки с таким именем или другим БИН/ИИН. Дубль не создан',409,{references:names.map(r=>r.Ref_Key)});
  return found;
}
function partyData(input,taxField) {
  const prefix=/^ип(?:\s|$)/iu.test(input.name)?'ip':/^(?:тоо|too)(?:\s|$)/iu.test(input.name)?'llp':null;
  const kind=input.legalForm||(input.isIndividualEntrepreneur===true?'ip':prefix);
  if(!kind)fault('PARTY_LEGAL_FORM_REQUIRED','Укажите ИП, ТОО или физлицо: по 12 цифрам БИН/ИИН тип не определяется');
  if(input.isIndividualEntrepreneur!==undefined && input.isIndividualEntrepreneur!==(kind==='ip') || prefix && prefix!==kind)fault('PARTY_LEGAL_FORM_CONFLICT','Тип контрагента противоречит наименованию или признаку ИП',409);
  return {Description:input.name,НаименованиеПолное:input.name,[taxField]:input.taxId,
    ЮрФизЛицо:kind==='llp'?'ЮрЛицо':'ФизЛицо',ИндивидуальныйПредпринимательАдвокатЧастныйНотариус:kind==='ip',
    ...(input.kbe?{КБЕ:input.kbe}:{})};
}
function documentData(input,currencyRef) {
  const invoice={Date:`${input.date}T00:00:00`,ВалютаДокумента_Key:currencyRef,ДоговорКонтрагента_Key:input.contractRef||ZERO,
    КодНазначенияПлатежа:input.knp||'859',СуммаДокумента:input.amount,УчитыватьНДС:input.useVat,СуммаВключаетНДС:input.vatIncluded??false,
    КурсВзаиморасчетов:1,КратностьВзаиморасчетов:'1',Услуги:input.lines.map((line,index)=>({LineNumber:String(index+1),
      Содержание:line.description,Количество:line.quantity,Цена:line.price,Сумма:line.amount,...(line.vatAmount!==undefined?{СуммаНДС:line.vatAmount}:input.useVat?{}:{СуммаНДС:0}),
      ...(line.vatRateRef?{СтавкаНДС_Key:line.vatRateRef}:{}),...(line.itemRef?{Номенклатура_Key:line.itemRef}:{})}))};
  if(input.direction==='supplier') {
    if(!input.number)fault('INVOICE_NUMBER_REQUIRED','Нужен номер входящего счёта');
    invoice.НомерВходящегоДокумента=input.number;invoice.ДатаВходящегоДокумента=invoice.Date;
  } else if(input.number) invoice.Number=input.number;
  return invoice;
}
function registerInvoiceTemplateRoutes(router,{db,Company,Contractor,Event,mutations,env=process.env,guard=async()=>{},clientFactory=()=>new ReadClient(env),onTasksChanged=()=>{},onContractorChanged=()=>{},printClientFactory=()=>new (require('./native-print.cjs').NativePrintClient)(env)}) {
  const identity=req=>({actorId:String(req.user.id||req.user._id),workspaceId:String(req.cachedWorkspace._id)});
  const connectionKey=()=>createHash('sha256').update(env.ONEC_BASE_URL.replace(/\/?$/,'/')).digest('hex');
  const plans=()=>db().collection('onecInvoicePlans');
  const use=fn=>async(req,res,next)=>{try {
    if(env.ONEC_WORKSPACE_ID!==identity(req).workspaceId||!env.ONEC_BASE_URL||!env.ONEC_USERNAME||!env.ONEC_PASSWORD)fault('ONEC_NOT_CONFIGURED','1С не подключена к этой рабочей области',503);
    await fn(req,res,clientFactory());
  }catch(e){if(e instanceof z.ZodError)return res.status(400).json({error:{code:'INVALID_INVOICE',message:'Проверьте поля счёта',issues:e.issues}});
    if(e.public||/^(HTTP_|NETWORK_|INVALID_|NOT_PUBLISHED|RESPONSE_)/.test(e.code||''))return res.status(e.status||424).json({error:{code:e.code,message:e.message,...(e.details?{details:e.details}:{})}});next(e);}};
  const nativeArtifact = row => row?.nativePrintArtifact || (row?.printArtifact?.source==='ONEC_NATIVE'?row.printArtifact:null);
  const view = row => ({planToken:row._id,state:row.state,completed:row.state==='completed',direction:row.input.direction,
    printReady:!!(nativeArtifact(row)||row.printArtifact),printSource:(nativeArtifact(row)||row.printArtifact)?.source||null,
    template:row.template,companyId:row.input.companyId,counterpartyRef:row.partyRef||null,amount:row.input.amount,
    workflow:row.input.workflow||'invoice_only',expenseDate:row.expenseDate||null,paymentDate:row.paymentCreatedAt?.slice(0,10)||row.paymentDate||null,sourceProjectId:row.sourceProjectId||null,contractRef:row.workflow?.contractRef||row.input.contractRef||null,knp:row.input.knp||'859',vat:row.vat||null,steps:row.steps,taskId:row.taskId||null,
    bankEnabled:false,bankPaymentSent:false,bankSettlementConfirmed:false,documentsPosted:row.steps.posting?.state==='completed',accountingPaid:row.steps.payment?.state==='completed',error:row.error||null});
  router.get('/onec/counterparty-lookup',use(async(req,res)=>{
    const taxId=z.string().regex(/^\d{12}$/).parse(req.query.taxId),legalForm=z.enum(['ip','llp','person']).parse(req.query.legalForm);
    if(legalForm!=='llp')return res.json({...identity(req),available:false,mode:'manual',reason:'Реестр юрлиц не используется для ИП и физлиц'});
    if(!env.EGOV_API_KEY)return res.json({...identity(req),available:false,mode:'manual',reason:'API реестра юрлиц не подключён; используйте подтверждённые реквизиты счёта'});
    try {const result=await lookupRegistry(taxId,{apiKey:env.EGOV_API_KEY});res.json({...identity(req),available:!!result.profile,mode:result.profile?'registry':'manual',...result});}
    catch(error){res.json({...identity(req),available:false,mode:'manual',reason:'Реестр временно недоступен; используйте подтверждённые реквизиты счёта'});}
  }));
  async function getPlan(req) {
    const planToken=z.string().uuid().parse(req.body?.planToken||req.query.planToken);
    const row=await plans().findOne({_id:planToken,...identity(req),connectionKey:connectionKey()});
    if(!row)fault('INVOICE_PLAN_NOT_FOUND','План не найден в текущей базе и рабочей области',404);return row;
  }
  let expenseLinkIndex;
  async function resolveExpense(req,row,input) {
    if(!row.linkedOperationId&&row.taskId){const task=await db().collection('businessTasks').findOne({_id:row.taskId,workspaceId:row.workspaceId,'evidence.invoicePlanId':row._id});if(task?.evidence?.operationId)row.linkedOperationId=task.evidence.operationId;}
    const expense=await existingExpense({Contractor,Event,req,row,input});if(!expense)return null;
    // Pin the invoice-to-expense relation once. A different invoice cannot
    // silently reuse this expense merely because vendor/date/amount coincide.
    if(!expenseLinkIndex)expenseLinkIndex=plans().createIndex({workspaceId:1,connectionKey:1,linkedOperationId:1},{unique:true,partialFilterExpression:{linkedOperationId:{$type:'string'}}}).catch(e=>{expenseLinkIndex=null;throw e;});
    await expenseLinkIndex;await guard(req);
    try{await plans().updateOne({_id:row._id,...identity(req)},{$set:{linkedOperationId:expense.id}});row.linkedOperationId=expense.id;}
    catch(e){if(e.code!==11000)throw e;if(input.existingOperationId||row.linkedOperationId)fault('OPERATION_LINK_CONFLICT','Этот расход уже связан с другим счётом',409);return null;}
    return expense;
  }
  router.get('/onec/invoices/templates',use(async(req,res,client)=>{
    const templates=await Promise.all(Object.keys(DIRECTIONS).map(direction=>loadTemplate(db(),client,connectionKey(),direction)));
    res.json({...identity(req),templates:templates.map(row=>({id:row._id,direction:row.direction,collection:row.collection,version:row.version,schemaFingerprint:row.schemaFingerprint,checkedAt:row.checkedAt,transport:row.transport})),supported:{currency:['KZT'],lines:['services']},bankEnabled:false});
  }));
  router.post('/onec/invoices/prepare',use(async(req,res,client)=>{
    const input=prepareSchema.parse(req.body),key=digest([identity(req),connectionKey(),input.idempotencyKey]);
    const old=await plans().findOne({creationKey:key});
    const company=await mutations.company(req,input.companyId);
    if(input.direction==='customer') {
      // A replay uses the original tax settings, even if the card has changed.
      const seller=old ? {useVat:old.input.useVat,vatPercent:old.input.vatPercent,vatIncluded:old.documentData.СуммаВключаетНДС,vatAmount:old.vat?.amount} : {useVat:company.vatPayer,vatPercent:company.vatPercent,vatIncluded:company.vatIncluded};
      if(input.useVat===undefined) {
        if(typeof seller.useVat!=='boolean')fault('SELLER_VAT_REQUIRED','В карточке продавца не указан признак плательщика НДС. Заполните его или укажите НДС в поручении',409);
        input.useVat=seller.useVat;
      }
      if(input.useVat) {
        input.vatIncluded ??= seller.vatIncluded ?? true;
        if(input.vatPercent===undefined && input.vatAmount===undefined && !input.lines.some(line=>line.vatPercent!==undefined||line.vatAmount!==undefined||line.vatRateRef)) {
          if(old && seller.vatPercent===undefined && seller.vatAmount!==undefined)input.vatAmount=seller.vatAmount;
          else input.vatPercent=seller.vatPercent ?? 16;
        }
      }
    } else if(typeof input.useVat!=='boolean')fault('SUPPLIER_VAT_REQUIRED','Перенесите НДС из исходного счёта поставщика');
    const reuse=async (previous,conflictCode='INVOICE_DATA_CONFLICT')=>{
      if(previous.actorId!==identity(req).actorId)fault('INVOICE_PLAN_OWNED_BY_ANOTHER_ACTOR','Счёт уже обрабатывается другим оператором. Новый документ не создан',409);
      const fields=invoiceDifferences(previous,input);
      if(fields.length)fault(conflictCode,`Параметры отличаются от сохранённого счёта: ${fields.join(', ')}. Новый документ не создан`,409,{planToken:previous._id,fields});
      if(input.paymentDate&&input.paymentDate!==(previous.paymentCreatedAt?.slice(0,10)||previous.paymentDate)) {
        await guard(req);
        const changed=await plans().findOneAndUpdate({_id:previous._id,...identity(req),paymentCreatedAt:{$exists:false},'steps.payment':{$exists:false},$or:[{leaseUntil:{$exists:false}},{leaseUntil:{$lt:new Date()}}]},{$set:{paymentDate:input.paymentDate}},{returnDocument:'after'});
        if(!changed)fault('PAYMENT_DATE_LOCKED','Платёжное поручение уже создаётся или создано. Его дату автоматически менять нельзя',409,{planToken:previous._id,paymentDate:previous.paymentCreatedAt?.slice(0,10)||previous.paymentDate||null});
        Object.assign(previous,changed);
      }
      const expense=await resolveExpense(req,previous,input);
      await requestProgress(db(),req,'Продолжаю прежний план счёта');
      return res.json({...identity(req),...view(previous),invoice:previous.documentData,existingExpense:expense,replayed:true});
    };
    if(old)return reuse(old,'IDEMPOTENCY_CONFLICT');
    await requestProgress(db(),req,'Ищу контрагента и реквизиты в 1С');
    const invoiceIdentity=digest([company.onecSync.ref,input.direction,input.counterparty.taxId,input.number||input.idempotencyKey,input.date]);
    const previous=await plans().findOne({workspaceId:identity(req).workspaceId,connectionKey:connectionKey(),invoiceIdentity});
    if(previous)return reuse(previous);
    const org=(await client.get({collection:'Catalog_Организации',id:company.onecSync.ref})).object;
    if(org.DeletionMark||company.identificationNumber && String(org.ИдентификационныйНомер||'').trim()!==company.identificationNumber)fault('IDENTITY_MISMATCH','БИН организации не совпадает с карточкой INDEX12',409);
    const template=await loadTemplate(db(),client,connectionKey(),input.direction);
    const [party,currencies]=await Promise.all([resolveParty(client,template,input.counterparty),client.query({collection:'Catalog_Валюты',filter:`БуквенныйКод eq ${literal(input.currency)} and DeletionMark eq false`,top:2})]);
    if(currencies.rows.length!==1)fault('CURRENCY_AMBIGUOUS','Валюта счёта не найдена однозначно',409);
    if(!party&&input.contractRef&&input.contractRef!==ZERO)fault('CONTRACT_MISMATCH','Нельзя привязать существующий договор к новому контрагенту',409);
    const normalized = await normalizeInvoiceVat(input,client);
    const data=documentData(normalized,currencies.rows[0].Ref_Key);
    const workflow=await prepareWorkflow(client,normalized,{org,currencyRef:currencies.rows[0].Ref_Key,partyRef:party?.Ref_Key,documentData:data});
    const newPartyData=party?null:partyData(input.counterparty,template.taxField);
    if(newPartyData && input.counterparty.residenceCountryCode) {
      const country=await client.query({collection:'Catalog_КлассификаторСтранМира',filter:`КодАльфа2 eq ${literal(input.counterparty.residenceCountryCode)} and DeletionMark eq false`,top:2});
      if(country.rows.length!==1)fault('COUNTRY_AMBIGUOUS','Страна резидентства не найдена однозначно в 1С',409);
      newPartyData.СтранаРезидентства_Key=country.rows[0].Ref_Key;
    }
    if(newPartyData)await validateObjectData(client,'Catalog_Контрагенты',newPartyData,{create:true});
    await validateCustomerInvoice(DIRECTIONS.customer,{...data,Организация_Key:org.Ref_Key,Контрагент_Key:party?.Ref_Key||ZERO},client,{allowUnresolvedCounterparty:!party});
    await validateObjectData(client,DIRECTIONS[input.direction],{...data,Контрагент_Key:party?.Ref_Key||ZERO},{create:true});
    if(input.contractRef && input.contractRef!==ZERO) {
      const contract=(await client.get({collection:'Catalog_ДоговорыКонтрагентов',id:input.contractRef})).object;
      if(contract.DeletionMark||contract.Owner_Key!==party?.Ref_Key||contract.Организация_Key!==org.Ref_Key||contract.ВалютаВзаиморасчетов_Key!==currencies.rows[0].Ref_Key)fault('CONTRACT_MISMATCH','Договор не соответствует контрагенту, организации или валюте',409);
    }
    let bankRef=null;
    if(input.counterparty.iban) {
      if(!input.counterparty.bic)fault('BANK_BIC_REQUIRED','Для сохранения банковского счёта нужен БИК');
      const banks=await client.query({collection:'Catalog_Банки',filter:`БИК eq ${literal(input.counterparty.bic)} and DeletionMark eq false`,top:2});
      if(banks.rows.length!==1)fault('BANK_REFERENCE_AMBIGUOUS','Банк по БИК не найден однозначно в справочнике 1С',409);
      bankRef=banks.rows[0].Ref_Key;
    }
    const source=input.sourceTaskId?await db().collection('teamChatTasks').findOne({_id:input.sourceTaskId,workspaceId:identity(req).workspaceId,deletedAt:{$exists:false}}):null;
    if(input.sourceTaskId && (!source||String(req.cachedWorkspace.userId)!==identity(req).actorId))fault('SOURCE_TASK_UNAVAILABLE','Исходная рабочая задача недоступна',404);
    const project=input.projectId?await db().collection('projects').findOne({_id:new (require('mongoose').Types.ObjectId)(input.projectId),...scopeQuery(req.businessScope,identity(req).workspaceId)}):null;
    if(input.projectId&&!project)fault('PROJECT_UNAVAILABLE','Проект недоступен в рабочей области',404);
    if(input.pdfId&&!await db().collection('onecPurchaseFiles').findOne({_id:input.pdfId,...identity(req)}))fault('FILE_UNAVAILABLE','Оригинал счёта недоступен',404);
    await plans().createIndex({creationKey:1},{unique:true});
    await plans().createIndex({workspaceId:1,connectionKey:1,invoiceIdentity:1},{unique:true});
    const row={_id:randomUUID(),followupTaskId:input.direction==='supplier'?randomUUID():null,...identity(req),scope:req.businessScope,connectionKey:connectionKey(),creationKey:key,requestHash:digest(input),invoiceIdentity,input,
      organizationRef:org.Ref_Key,companyName:company.name,expenseDate:input.expenseDate||localTimestamp().slice(0,10),...(input.paymentDate?{paymentDate:input.paymentDate}:{}),sourceProjectId:project?String(project._id):source?.projectId||null,sourceProjectName:project?.name||source?.projectName||'',
      template:{id:template._id,schemaFingerprint:template.schemaFingerprint,version:template.version,transport:template.transport},taxField:template.taxField,
      partyRef:party?.Ref_Key||null,partyNeedsEnrichment:!!party?.identityIncomplete,partyData:newPartyData,currencyRef:currencies.rows[0].Ref_Key,bankRef,documentData:data,workflow,vat:{included:normalized.vatIncluded,amount:normalized.vatAmount??0,lines:normalized.lines.map(line=>({rateRef:line.vatRateRef||null,percent:line.vatPercent??null,amount:line.vatAmount}))},state:'prepared',
      steps:{party:{operationId:stableUuid([connectionKey(),identity(req).workspaceId,input.counterparty.taxId,'party'])},bank:{operationId:randomUUID()},partyBank:{operationId:randomUUID()},invoice:{operationId:randomUUID()}},createdAt:new Date()};
    if(party)row.steps.party={...row.steps.party,state:'completed',id:party.Ref_Key};
    await guard(req);
    await requestProgress(db(),req,party?(party.identityIncomplete?'Контрагент найден; дополню пустые реквизиты':'Контрагент найден; реквизиты проверены'):'Контрагент не найден; подготовлено создание');
    try{await plans().insertOne(row);}catch(e){if(e.code===11000){const duplicate=await plans().findOne({workspaceId:row.workspaceId,connectionKey:row.connectionKey,invoiceIdentity:row.invoiceIdentity});if(duplicate)return reuse(duplicate);}throw e;}
    res.json({...identity(req),...view(row),existingExpense:await resolveExpense(req,row,input),plan:['Сопоставить или создать контрагента без дублей','Сохранить реквизиты банковского счёта в 1С (без подключения к банку)','Создать непроведённый счёт целиком по шаблону'],invoice:data});
  }));
  router.get('/onec/invoices/status',use(async(req,res)=>res.json({...identity(req),...view(await getPlan(req))})));
  router.get('/onec/invoices/print-capabilities',use(async(req,res,client)=>{
    const companyId=req.query.companyId?z.string().regex(/^[a-f\d]{24}$/i).parse(req.query.companyId):null;
    const company=companyId?await mutations.company(req,companyId):null;
    res.json({...identity(req),...await require('./invoice-print.cjs').printCapabilities({env,printer:printClientFactory(),client,company})});
  }));
  router.get('/onec/invoices/pdf',use(async(req,res,client)=>{
    const row=await getPlan(req);
    if(row.state!=='completed'||row.input.direction!=='customer')fault('CUSTOMER_INVOICE_NOT_READY','Для печати нужен сохранённый счёт покупателю',409);
    const company=await mutations.company(req,row.input.companyId,row.organizationRef);
    const [invoice]=await Promise.all([
      client.get({collection:DIRECTIONS.customer,id:row.steps.invoice.id}).then(r=>r.object),
    ]);
    if(invoice.DeletionMark||invoice.Организация_Key!==row.organizationRef||invoice.Контрагент_Key!==row.partyRef||invoice.ВалютаДокумента_Key!==row.currencyRef||cents(invoice.СуммаДокумента)!==cents(row.input.amount))fault('INVOICE_CHANGED','Сохранённый счёт изменён, требуется сверка перед отправкой',409);
    const cache=db().collection('onecInvoicePrintFiles');
    async function pinned(artifact){
      if(!artifact||!['ONEC_NATIVE','INDEX12_FROM_SAVED_ONEC'].includes(artifact.source))fault('PRINT_ARTIFACT_UNAVAILABLE','Сохранённый PDF недоступен',409);
      if(artifact.dataVersion!==invoice.DataVersion)fault('INVOICE_CHANGED','Счёт изменён после формирования файла. Нужна сверка, прежний файл не отправлен повторно',409);
      const saved=await cache.findOne({_id:artifact.key,workspaceId:row.workspaceId,organizationRef:row.organizationRef,invoiceRef:invoice.Ref_Key,source:artifact.source,dataVersion:invoice.DataVersion});
      if(!saved)fault('PRINT_ARTIFACT_UNAVAILABLE','Сохранённый PDF 1С недоступен. Счёт повторно не создавайте',409);
      return saved;
    }
    const nativeOnly=req.query.nativeOnly==='true'||env.ONEC_INVOICE_PRINT_MODE==='native';
    const currentPin=nativeArtifact(row)||(!nativeOnly?row.printArtifact:null);
    let artifact=currentPin?await pinned(currentPin):null;
    if(!artifact){
      const printer=printClientFactory(),capabilities=await require('./invoice-print.cjs').printCapabilities({env:nativeOnly?{...env,ONEC_INVOICE_PRINT_MODE:'native'}:env,printer,client});
      if(!capabilities.available)fault(capabilities.code||'NATIVE_PRINT_NOT_CONFIGURED','Счёт уже сохранён в 1С. '+capabilities.message+' Повторно создавать счёт нельзя.',503);
      let data=null;
      if(capabilities.source==='INDEX12_FROM_SAVED_ONEC') {
        const contractor=row.contractorId?await Contractor.findOne({_id:row.contractorId,...scopeQuery(req.businessScope,row.workspaceId)}).lean():null;
        data=await require('./invoice-pdf.cjs').loadInvoicePrintData(client,{invoice,company,contractor,taxField:row.taxField,expectedTaxId:row.input.counterparty.taxId,executorName:env.ONEC_USERNAME});
      }
      const cacheKey=digest([row.connectionKey,row.workspaceId,row.organizationRef,invoice.Ref_Key,invoice.DataVersion,capabilities.source,capabilities.form,data?digest(data):null]);
      artifact=await cache.findOne({_id:cacheKey,source:capabilities.source});
      if(!artifact){
        const bytes=data?await require('./invoice-pdf.cjs').renderInvoicePdf(data,{createdAt:row.createdAt}):await printer.print({invoiceRef:invoice.Ref_Key,organizationRef:row.organizationRef,dataVersion:invoice.DataVersion,form:capabilities.form});
        const latest=(await client.get({collection:DIRECTIONS.customer,id:invoice.Ref_Key})).object;
        if(latest.Ref_Key!==invoice.Ref_Key||latest.DataVersion!==invoice.DataVersion)fault('INVOICE_CHANGED','Счёт изменился во время выгрузки PDF. Файл не отправлен; повторно создавать счёт нельзя',409);
        artifact={_id:cacheKey,workspaceId:row.workspaceId,organizationRef:row.organizationRef,invoiceRef:invoice.Ref_Key,dataVersion:invoice.DataVersion,source:capabilities.source,form:capabilities.form,number:invoice.Number,amount:invoice.СуммаДокумента,data:bytes,createdAt:new Date()};
        await cache.updateOne({_id:cacheKey},{$setOnInsert:artifact},{upsert:true});
      }
      const pin={key:cacheKey,dataVersion:invoice.DataVersion,source:artifact.source,form:artifact.form};
      const field=artifact.source==='ONEC_NATIVE'?'nativePrintArtifact':'printArtifact';
      const claimed=await plans().updateOne({_id:row._id,$or:[{[field]:{$exists:false}},{[field]:null}]},{$set:{[field]:pin}});
      if(!claimed.modifiedCount)artifact=await pinned((await plans().findOne({_id:row._id}))[field]);
    }
    // Preserve the earlier local PDF as history. Its uploaded UUID stays immutable.
    // The original 1C PDF has a separate, stable delivery ID when replacing it.
    const replacedLocal=artifact.source==='ONEC_NATIVE'&&!!row.printArtifact&&row.printArtifact.source!=='ONEC_NATIVE';
    res.set('Cache-Control','private, no-store');res.json({...identity(req),planToken:row._id,invoiceRef:invoice.Ref_Key,number:artifact.number,amount:artifact.amount,
      printSource:artifact.source,...(replacedLocal?{deliveryRevision:'native'}:{}),file:{name:`Счет на оплату № ${String(artifact.number).replace(/[^\p{L}\p{N}._-]/gu,'_')} от ${invoice.Date.slice(0,10).split('-').reverse().join('.')}.pdf`,mimeType:'application/pdf',dataBase64:fileBuffer(artifact).toString('base64')}});
  }));

  async function save(row,values) {Object.assign(row,values);await plans().updateOne({_id:row._id},{$set:values});}
  async function syncParty(req,client,row,contractorId) {
    if(row.contractorId&&row.contractorId!==contractorId)fault('COUNTERPARTY_LINK_CONFLICT','План уже связан с другой карточкой INDEX12',409);
    const contractor=await Contractor.findOne({_id:contractorId,...scopeQuery(req.businessScope,identity(req).workspaceId)}).lean();
    if(!contractor||contractor.identificationNumber!==row.input.counterparty.taxId)fault('COUNTERPARTY_LINK_CONFLICT','Карточка INDEX12 не совпадает с БИН/ИИН счёта',409);
    if(row.partySyncedAt)return contractor;
    if(!req.mcpContext?.grant?.scopes?.includes('update'))fault('UPDATE_AUTHORIZATION_REQUIRED','Для синхронизации реквизитов нужно право update',403);
    await guard(Object.assign(Object.create(req),{onecInvoiceNeedsUpdate:true}));
    if(contractor.onecSync?.ref&&(contractor.onecSync.ref!==row.partyRef||contractor.onecSync.connectionKey!==row.connectionKey))fault('COUNTERPARTY_LINK_CONFLICT','Карточка связана с другой записью или базой 1С',409);
    const duplicate=await Contractor.findOne({_id:{$ne:contractor._id},...scopeQuery(req.businessScope,row.workspaceId),'onecSync.ref':row.partyRef}).lean();
    if(duplicate)fault('COUNTERPARTY_LINK_CONFLICT','Эта запись 1С уже связана с другой карточкой INDEX12',409);
    const party=(await client.get({collection:'Catalog_Контрагенты',id:row.partyRef})).object;
    if(party.DeletionMark||String(party[row.taxField]||'').trim()!==row.input.counterparty.taxId)fault('COUNTERPARTY_IDENTITY_CHANGED','БИН/ИИН карточки 1С изменён',409);
    const {profileInput}=require('../company-profile.cjs');
    const fields=profileInput({legalName:party.НаименованиеПолное||party.Description,...(party.КБЕ?{kbe:party.КБЕ}:{})});
    for(const [target,source] of [['legalAddress','ЮридическийАдрес'],['phone','Телефон'],['email','ЭлектроннаяПочта']])if(typeof party[source]==='string'&&party[source].trim())fields[target]=party[source].trim();
    if(row.steps.bank?.id) {
      const bank=(await client.get({collection:'Catalog_БанковскиеСчета',id:row.steps.bank.id})).object;
      if(bank.Owner!==row.partyRef||bank.DeletionMark)fault('BANK_ACCOUNT_MISMATCH','Банковский счёт контрагента изменён',409);
      const info=(await client.get({collection:'Catalog_Банки',id:bank.Банк_Key})).object;
      const entry={iban:bank.НомерСчета,bankName:info.Description||'',bic:info.БИК||'',currency:row.input.currency};
      fields.bankAccounts=[entry,...(contractor.bankAccounts||[]).filter(b=>b.iban!==entry.iban)];
    }
    const checkedAt=new Date().toISOString(),sync={source:'1С',collection:'Catalog_Контрагенты',ref:row.partyRef,connectionKey:row.connectionKey,
      name:party.Description||'',identificationNumber:row.input.counterparty.taxId,checkedAt,missing:fields.legalAddress||contractor.legalAddress?[]:['legalAddress'],warnings:[]};
    const version=contractor.profileVersion||0,filter=version?{profileVersion:version}:{$or:[{profileVersion:0},{profileVersion:{$exists:false}}]};
    const saved=await Contractor.findOneAndUpdate({_id:contractor._id,userId:contractor.userId,workspaceId:contractor.workspaceId??null,identificationNumber:row.input.counterparty.taxId,...filter},{$set:{...fields,onecSync:sync},$inc:{profileVersion:1}},{new:true,runValidators:true}).lean();
    if(!saved)fault('PROFILE_VERSION_CONFLICT','Карточка INDEX12 изменена во время сверки',409);
    await save(row,{contractorId,partySyncedAt:checkedAt});onContractorChanged(req,saved);return saved;
  }
  router.post('/onec/invoices/sync-party',use(async(req,res,client)=>{
    const row=await getPlan(req),contractorId=z.string().regex(/^[a-f\d]{24}$/i).parse(req.body.contractorId);
    if(row.state!=='completed')fault('INVOICE_NOT_READY','Сначала завершите создание документов',409);
    const contractor=await syncParty(req,client,row,contractorId);
    res.json({...identity(req),planToken:row._id,contractorId:String(contractor._id),synced:true});
  }));
  async function create(req,client,row,step,collection,data) {
    if(row.steps[step].state==='completed')return row.steps[step].id;
    let result;const response={status(){return this;},json(value){result=value;return this;}};
    await mutations.create(Object.assign(Object.create(req),{body:{companyId:row.input.companyId,collection,data,operationId:row.steps[step].operationId}}),response,client);
    // One read of the assigned GUID can recover a lost acknowledgement. Never
    // resend a write or rotate its key when the result remains unknown.
    if(result.uncertain && mutations.status){await requestProgress(db(),req,'Сверяю результат записи в 1С');await mutations.status(Object.assign(Object.create(req),{params:{operationId:row.steps[step].operationId}}),response,client);}
    row.steps[step]={...row.steps[step],state:result.completed?'completed':result.state,id:result.id||result.objectId||null};
    await save(row,{steps:row.steps});
    if(!result.completed)fault('INVOICE_STEP_UNCONFIRMED','Результат шага не подтверждён. Проверьте onec_mutation_status с прежним operationId; новый счёт не создавайте',409,{step,operationId:row.steps[step].operationId});
    await requestProgress(db(),req,({party:'Контрагент создан',bank:'Банковские реквизиты сохранены',invoice:'Счёт сохранён в 1С',payment:'Платёжное поручение создано',contract:'Запись договора создана'})[step]||(step.startsWith('item')?'Номенклатура создана':'Запись 1С подтверждена'),'completed');
    return result.id;
  }
  router.post('/onec/invoices/execute',use(async(req,res,client)=>{
    if(env.ONEC_PURCHASE_WRITES!=='true'||!req.mcpContext?.grant?.scopes?.includes('imports:direct'))fault('DIRECT_AUTHORIZATION_REQUIRED','Нужно прямое разрешение на создание документов',403);
    const row=await getPlan(req);
    if(req.body.operationId){const id=z.string().regex(/^[a-f\d]{24}$/i).parse(req.body.operationId);await resolveExpense(req,row,{...row.input,existingOperationId:id});}
    if(row.state==='completed')return res.json({...identity(req),...view(row),replayed:true});
    if((row.workflow || row.partyNeedsEnrichment || row.input.counterparty.iban) && !req.mcpContext.grant.scopes.includes('update'))fault('UPDATE_AUTHORIZATION_REQUIRED','Для полной цепочки документов и синхронизации карточки нужно право update',403);
    await guard(req);const company=await mutations.company(req,row.input.companyId,row.organizationRef);
    if(row.input.direction==='customer') {
      const printing=await require('./invoice-print.cjs').printCapabilities({env,printer:printClientFactory(),client,company});
      if(!printing.available)fault(printing.code||'NATIVE_PRINT_NOT_CONFIGURED',printing.message,503);
    }
    const lease=randomUUID(),claimed=await plans().findOneAndUpdate({_id:row._id,$or:[{leaseUntil:{$exists:false}},{leaseUntil:{$lt:new Date()}}]},{$set:{lease,leaseUntil:new Date(Date.now()+180000),state:'running'}},{returnDocument:'after'});
    if(!claimed)return res.status(202).json({...identity(req),...view(row),inProgress:true});Object.assign(row,claimed);
    if(req.headers['x-index12-execution-id'])await plans().updateOne({_id:row._id},{$addToSet:{executionIds:req.headers['x-index12-execution-id']}});
    try {
      const template=await loadTemplate(db(),client,connectionKey(),row.input.direction),party=row.input.counterparty;
      if(template.schemaFingerprint!==row.template.schemaFingerprint)fault('INVOICE_TEMPLATE_CHANGED','Опубликованная схема изменилась; записи остановлены',409);
      if(!row.partyRef) {
        const claimKey=digest([connectionKey(),identity(req).workspaceId,party.taxId]);
        const claims=db().collection('onecInvoicePartyClaims');
        await claims.updateOne({_id:claimKey},{$setOnInsert:{actorId:identity(req).actorId,createdAt:new Date()}},{upsert:true});
        const claim=await claims.findOne({_id:claimKey});
        if(claim.actorId!==identity(req).actorId)fault('PARTY_CREATION_IN_PROGRESS','Создание этого контрагента уже закреплено за другим оператором. Сначала сверка результата',409);
        if(['sending','uncertain','validating'].includes(row.steps.party.state))await save(row,{partyRef:await create(req,client,row,'party','Catalog_Контрагенты',row.partyData)});
        const existing=await resolveParty(client,template,party);
        if(existing) await save(row,{partyRef:existing.Ref_Key,partyNeedsEnrichment:!!existing.identityIncomplete,steps:{...row.steps,party:{...row.steps.party,state:'completed',id:existing.Ref_Key}}});
        else {
          // Same tax identity shares one journal key across invoice plans.
          await save(row,{partyRef:await create(req,client,row,'party','Catalog_Контрагенты',row.partyData)});
        }
      }
      if(row.partyNeedsEnrichment && row.steps.partyIdentity?.state!=='completed') {
        const card=(await client.get({collection:'Catalog_Контрагенты',id:row.partyRef})).object;
        const taxId=String(card[row.taxField]||'').trim();
        if(card.DeletionMark || card.IsFolder || taxId && taxId!==party.taxId || ![card.Description,card.НаименованиеПолное].some(name=>name&&normalizeName(name)===normalizeName(party.name)))fault('COUNTERPARTY_IDENTITY_CHANGED','Карточка контрагента изменена; заполненные чужие реквизиты не перезаписаны',409);
        if(taxId===party.taxId && !row.steps.partyIdentity?.expectedVersion) {
          row.steps.partyIdentity={state:'completed',id:row.partyRef};await save(row,{steps:row.steps});
        } else {
          if(!row.steps.partyIdentity) {
            const data={[row.taxField]:party.taxId,...(!String(card.КБЕ||'').trim()&&party.kbe?{КБЕ:party.kbe}:{}),...(!String(card.НаименованиеПолное||'').trim()?{НаименованиеПолное:party.name}:{})};
            row.steps.partyIdentity={operationId:randomUUID(),expectedVersion:card.DataVersion,data};await save(row,{steps:row.steps});
          }
          const step=row.steps.partyIdentity;let result;const response={status(){return this;},json(value){result=value;return this;}};
          await mutations.update(Object.assign(Object.create(req),{onecInvoiceNeedsUpdate:true,body:{companyId:row.input.companyId,collection:'Catalog_Контрагенты',id:row.partyRef,expectedVersion:step.expectedVersion,operationId:step.operationId,data:step.data}}),response,client);
          row.steps.partyIdentity={...step,state:result.completed?'completed':result.state,id:row.partyRef};await save(row,{steps:row.steps});
          if(!result.completed)fault('INVOICE_STEP_UNCONFIRMED','Дополнение реквизитов не подтверждено; сверяйте прежний operationId',409,{step:'partyIdentity',operationId:step.operationId});
        }
      }
      if(party.iban && ['sending','uncertain','validating'].includes(row.steps.bank.state))await create(req,client,row,'bank','Catalog_БанковскиеСчета',{Description:party.iban,НомерСчета:party.iban,Owner:row.partyRef,Owner_Type:'StandardODATA.Catalog_Контрагенты',Банк_Key:row.bankRef,ВалютаДенежныхСредств_Key:row.currencyRef});
      if(party.iban && row.steps.bank.state!=='completed') {
        const matches=await client.query({collection:'Catalog_БанковскиеСчета',filter:`НомерСчета eq ${literal(party.iban)} and DeletionMark eq false`,top:2});
        if(matches.rows.length>1)fault('DUPLICATE_BANK_ACCOUNT','В 1С несколько банковских счетов с этим IBAN',409);
        if(matches.rows.length) {
          const bank=matches.rows[0];if(bank.Owner!==row.partyRef||bank.Owner_Type!=='StandardODATA.Catalog_Контрагенты'||bank.Банк_Key!==row.bankRef||bank.ВалютаДенежныхСредств_Key!==row.currencyRef)fault('BANK_ACCOUNT_MISMATCH','IBAN связан с другим контрагентом, банком или валютой',409);
          await save(row,{steps:{...row.steps,bank:{...row.steps.bank,state:'completed',id:bank.Ref_Key}}});
        } else await create(req,client,row,'bank','Catalog_БанковскиеСчета',{Description:party.iban,НомерСчета:party.iban,Owner:row.partyRef,Owner_Type:'StandardODATA.Catalog_Контрагенты',Банк_Key:row.bankRef,ВалютаДенежныхСредств_Key:row.currencyRef});
      }
      if(party.iban && row.steps.partyBank?.state!=='completed') {
        const card=(await client.get({collection:'Catalog_Контрагенты',id:row.partyRef})).object;
        const main=card.ОсновнойБанковскийСчет_Key;
        if(row.partyData && main && main!==ZERO && main!==row.steps.bank.id)fault('PRIMARY_BANK_ACCOUNT_CHANGED','Основной банковский счёт новой карточки уже изменён. Нужна сверка',409);
        row.steps.partyBank ||= {operationId:randomUUID()};
        if(main && main!==ZERO && !row.steps.partyBank.expectedVersion) {
          row.steps.partyBank={...row.steps.partyBank,state:'completed',id:row.partyRef};await save(row,{steps:row.steps});
        } else {
          row.steps.partyBank.expectedVersion ||= card.DataVersion;await save(row,{steps:row.steps});
          let result;const response={status(){return this;},json(value){result=value;return this;}};
          await mutations.update(Object.assign(Object.create(req),{onecInvoiceNeedsUpdate:true,body:{companyId:row.input.companyId,collection:'Catalog_Контрагенты',id:row.partyRef,expectedVersion:row.steps.partyBank.expectedVersion,operationId:row.steps.partyBank.operationId,data:{ОсновнойБанковскийСчет_Key:row.steps.bank.id}}}),response,client);
          row.steps.partyBank={...row.steps.partyBank,state:result.completed?'completed':result.state,id:row.partyRef};await save(row,{steps:row.steps});
          if(!result.completed)fault('INVOICE_STEP_UNCONFIRMED','Привязка банковского счёта не подтверждена; сверяйте onec_mutation_status',409,{step:'partyBank',operationId:row.steps.partyBank.operationId});
        }
      }
      const workflowCreate=async(step,collection,data)=>{
        if(!row.steps[step]){row.steps[step]={operationId:stableUuid([row.connectionKey,row.workspaceId,row.input.companyId,collection,data])};await save(row,{steps:row.steps});}
        return create(req,client,row,step,collection,data);
      };
      await materializeWorkflow(row,{client,create:workflowCreate,save:values=>save(row,values)});
      const followupLink=new URL(env.FRONTEND_URL||'https://index12.com');followupLink.searchParams.set('calendarTask',row.followupTaskId||'');followupLink.searchParams.set('calendarWorkspace',row.workspaceId);
      const collection=DIRECTIONS[row.input.direction], data={...row.documentData,Контрагент_Key:row.partyRef,
        Комментарий:`INDEX12 invoice plan ${row._id}. ${row.input.contractRef?'Договор указан в источнике.':'Без договора.'} ${row.sourceProjectName?'Проект: '+row.sourceProjectName+'.':''} ${row.input.sourceTaskId?'Исходная задача: '+row.input.sourceTaskId+'.':''} ${row.followupTaskId?'Закрывающие документы: '+String(followupLink):''}`};
      if(row.steps.invoice.state!=='completed') {
        let filter=`Организация_Key eq guid'${row.organizationRef}' and Контрагент_Key eq guid'${row.partyRef}' and DeletionMark eq false`;
        filter+=row.input.direction==='supplier'?` and НомерВходящегоДокумента eq ${literal(row.input.number)} and ДатаВходящегоДокумента eq datetime'${row.documentData.ДатаВходящегоДокумента}'`:
          row.input.number?` and Number eq ${literal(row.input.number)} and Date ge datetime'${row.input.date.slice(0,4)}-01-01T00:00:00' and Date lt datetime'${Number(row.input.date.slice(0,4))+1}-01-01T00:00:00'`:'';
        // A journaled attempt must be reconciled by its assigned GUID, not treated as a new duplicate.
        if(row.input.direction==='supplier'||row.input.number) {
          const duplicates=await client.query({collection,filter,select:'Ref_Key,Number,СуммаДокумента',top:2});
          const known=row.steps.invoice.id;
          if(duplicates.rows.some(item=>item.Ref_Key!==known))fault('ONEC_INVOICE_ALREADY_EXISTS','Такой счёт уже есть в 1С. Нужна сверка и привязка, дубль не создан',409,{references:duplicates.rows.map(item=>item.Ref_Key)});
        }
        await create(req,client,row,'invoice',collection,data);
      }
      if(row.workflow?.payment) {
        // Persist the first creation timestamp. A retry tomorrow keeps the same
        // document/date and must reconcile its original mutation key.
        if(!row.paymentCreatedAt){const now=localTimestamp();await save(row,{paymentCreatedAt:row.paymentDate?row.paymentDate+now.slice(10):now});}
        await workflowCreate('payment','Document_ПлатежноеПоручениеИсходящее',paymentData(row));
        if(row.steps.posting?.state!=='completed') {
          const object=(await client.get({collection:'Document_ПлатежноеПоручениеИсходящее',id:row.steps.payment.id})).object;
          if(object.Оплачено!==true)fault('PAYMENT_PAID_MARK_MISMATCH','Флаг «Оплачено» платёжного поручения не сохранён',409);
          if(!row.steps.posting){row.steps.posting={operationId:randomUUID(),expectedVersion:object.DataVersion};await save(row,{steps:row.steps});}
          let result;const response={status(){return this;},json(value){result=value;return this;}};
          await mutations.posting(Object.assign(Object.create(req),{onecInvoiceNeedsUpdate:true,body:{companyId:row.input.companyId,collection:'Document_ПлатежноеПоручениеИсходящее',id:row.steps.payment.id,expectedVersion:row.steps.posting.expectedVersion,operationId:row.steps.posting.operationId,post:true}}),response,client);
          row.steps.posting={...row.steps.posting,state:result.completed?'completed':result.state,id:row.steps.payment.id};await save(row,{steps:row.steps});
          if(!result.completed)fault('INVOICE_STEP_UNCONFIRMED','Проведение не подтверждено; сверьте onec_mutation_status с прежним ключом',409,{step:'posting',operationId:row.steps.posting.operationId});
          await requestProgress(db(),req,'Платёжное поручение проведено','completed');
        }
      }
      await save(row,{state:'completed',error:null});
      if(row.input.pdfId)await db().collection('onecPurchaseFiles').updateOne({_id:row.input.pdfId,...identity(req)},{$unset:{expiresAt:''}});
    }catch(e){await save(row,{state:'partial',error:{code:e.code||'INVOICE_FAILED',message:e.message}});}
    finally{await plans().updateOne({_id:row._id,lease},{$unset:{lease:'',leaseUntil:''}});}
    res.json({...identity(req),...view(row)});
  }));
  router.post('/onec/invoices/followup',use(async(req,res,client)=>{
    const row=await getPlan(req);
    if(row.input.direction!=='supplier'||row.state!=='completed')fault('INVOICE_NOT_READY','Задача закрывающих создаётся для подтверждённого входящего счёта',409);
    const operationId=z.string().regex(/^[a-f\d]{24}$/i).parse(req.body.operationId);
    const operation=await Event.findOne({_id:operationId,...scopeQuery(req.businessScope,identity(req).workspaceId)}).lean();
    const contractor=operation && await Contractor.findOne({_id:operation.contractorId,...scopeQuery(req.businessScope,identity(req).workspaceId)}).lean();
    if(!operation||operation.type!=='expense'||String(operation.documentCompanyId || operation.companyId)!==row.input.companyId||cents(Math.abs(operation.amount))!==cents(row.input.amount)||contractor?.identificationNumber!==row.input.counterparty.taxId)fault('OPERATION_MISMATCH','Расход INDEX12 не соответствует счёту',409);
    if(row.workflow)await syncParty(req,client,row,String(contractor._id));
    await requestProgress(db(),req,'Синхронизирую реквизиты и создаю напоминание об АВР');
    const tasks=db().collection('businessTasks'),sourceKey=`onec-invoice:${row._id}`;
    const existing=await tasks.findOne({scope:row.scope,sourceKey});if(existing){if(existing.evidence.operationId!==operationId)fault('OPERATION_LINK_CONFLICT','Этот счёт уже связан с другим расходом INDEX12',409);return res.json({...identity(req),task:publicTask(existing),replayed:true});}
    await guard(req);const taskId=row.followupTaskId||randomUUID(),attachments=[];
    if(row.input.pdfId) {
      const file=await db().collection('onecPurchaseFiles').findOne({_id:row.input.pdfId,...identity(req)});
      if(!file)fault('FILE_UNAVAILABLE','Оригинал счёта недоступен',409);
      await db().collection('businessTaskFiles').updateOne({_id:file._id,scope:row.scope},{$setOnInsert:{_id:file._id,scope:row.scope,uploadedBy:row.actorId,name:file.name,mimeType:file.mimeType,size:file.size,data:fileBuffer(file),createdAt:new Date()},$addToSet:{taskIds:taskId},$unset:{expiresAt:''}},{upsert:true});attachments.push(fileMeta(file));
    }
    const sourceLink=new URL(env.FRONTEND_URL||'https://index12.com');sourceLink.searchParams.set('teamChat',row.workspaceId);if(row.input.sourceTaskId)sourceLink.searchParams.set('task',row.input.sourceTaskId);
    const task={_id:taskId,scope:row.scope,workspaceId:row.workspaceId,createdBy:row.actorId,projectId:row.sourceProjectId,projectName:row.sourceProjectName,
      companyId:null,party:{kind:'contractors',id:String(contractor._id)},partyName:contractor.name,title:`Закрывающие документы: ${contractor.name}`.slice(0,300),
      description:`${row.companyName}. Счёт №${row.input.number} от ${row.input.date}, ${row.input.amount} ${row.input.currency}.\n${row.steps.posting?.state==='completed'?'Платёжное поручение проведено с отметкой «Оплачено» по правилу владельца. Выгрузка и исполнение в банке вручную. Запросить АВР → получить и подтвердить АВР → при необходимости запросить и получить ЭСФ.':'После подтверждения оплаты оператором: запросить АВР → получить и подтвердить АВР → при необходимости запросить и получить ЭСФ. До подтверждения оплаты напоминания отключены.'}\n${row.input.lines.map(line=>line.description).join('; ')}`,
      status:'open',...(row.steps.posting?.state==='completed'?accountingPaidFollowup(row.actorId):waitingFollowup()),links:row.input.sourceTaskId?[{title:'Исходная рабочая задача',url:String(sourceLink)}]:[],attachments,
      source:'onec_invoice',sourceKey,evidence:{invoicePlanId:row._id,invoiceRef:row.steps.invoice.id,companyId:row.input.companyId,contractorId:String(contractor._id),operationId,sourceTaskId:row.input.sourceTaskId||null},version:0,reminderRevision:0,createdAt:new Date(),updatedAt:new Date()};
    await tasks.createIndex({scope:1,sourceKey:1},{unique:true,partialFilterExpression:{sourceKey:{$type:'string'}}});
    await tasks.updateOne({scope:row.scope,sourceKey},{$setOnInsert:task},{upsert:true});const saved=await tasks.findOne({scope:row.scope,sourceKey});
    await save(row,{taskId:saved._id});
    if(req.headers['x-index12-execution-id'])await plans().updateOne({_id:row._id},{$addToSet:{followupExecutionIds:req.headers['x-index12-execution-id']}});
    if(row.input.pdfId)await db().collection('onecPurchaseFiles').updateOne({_id:row.input.pdfId,...identity(req)},{$unset:{expiresAt:''}});
    onTasksChanged(req);res.json({...identity(req),task:publicTask(saved)});
  }));
}
module.exports={prepareSchema,registerInvoiceTemplateRoutes,loadTemplate,resolveParty,documentData,partyData,stableUuid};
