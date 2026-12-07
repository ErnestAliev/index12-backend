const { isSystemWithdrawal, normalizeTransferData } = require('./utils/transferSemantics');
// backend/server.js
const express = require('express');
const { normalizeProjectScope, equalProjectShares } = require('./utils/projectScope');
const cors = require('cors');
const mongoose = require('mongoose');
mongoose.set('transactionAsyncLocalStorage', true);
const changeHistory = require('./history/engine.cjs').createHistoryEngine({ mongoose });
const session = require('express-session');
const passport = require('passport');
const GoogleStrategy = require('passport-google-oauth20').Strategy;
const path = require('path');
const MongoStore = require('connect-mongo');
const http = require('http'); // 🟢 Native Node.js HTTP module
const socketIo = require('socket.io'); // 🟢 Socket.io
const crypto = require('crypto'); // 🟢 For invitation tokens
const { withDaySlotLock } = require('./utils/daySlotLock');
const { workspaceAccess } = require('./utils/operationAccess');
const { withRelatedOperationGuard } = require('./utils/relatedOperationGuard');
const { createPurchaseService, includePurchasePeers } = require('./utils/intercompanyPurchase');
const { registerMcpOperationRoutes, mcpVersionFilter, mcpAuditEntry } = require('./utils/mcpOperations');
const mcpEventHandlers = {};
const mcpEntityHandlers = {};
const captureMcpEntityHandler = (kind, handler) => (mcpEntityHandlers[kind] = handler);
const captureMcpHandler = (kind, handler) => (mcpEventHandlers[kind] = changeHistory.wrapHandler(handler));
const { createSubcategoryModel, validateEventSubcategory, registerSubcategoryRoutes, subcategorySnapshotFacet } = require('./utils/subcategories');

// 🟢 Загрузка .env
const envPath = path.resolve(__dirname, '.env');
require('dotenv').config({ path: envPath });

const app = express();
// 🟢 Создаем HTTP сервер явно для Socket.io
const server = http.createServer(app);

app.set('trust proxy', 1);

const PORT = process.env.PORT || 3000;
const FRONTEND_URL = process.env.FRONTEND_URL || 'http://localhost:5173';
const DB_URL = process.env.DB_URL;

console.log('--- ЗАПУСК СЕРВЕРА (v49.0 - PERFORMANCE OPTIMIZED / LEAN QUERIES) ---');

// 🟢 CRITICAL CHECK: Проверяем наличие DB_URL сразу
if (!DB_URL) {
    console.error('❌ КРИТИЧЕСКАЯ ОШИБКА: DB_URL не найден! Сервер не может запуститься.');
    process.exit(1);
} else {
    console.log('✅ DB_URL найден, инициализация...');
}

const ALLOWED_ORIGINS = [
    FRONTEND_URL,
    FRONTEND_URL.replace('https://', 'https://www.'),
    'http://localhost:5173',
    'http://127.0.0.1:5173'
];

// 🟢 Настройка Socket.io с CORS
const io = socketIo(server, {
    cors: {
        origin: (origin, callback) => {
            if (!origin || ALLOWED_ORIGINS.includes(origin) || (origin && origin.endsWith('.vercel.app'))) {
                callback(null, true);
            } else {
                callback(null, true);
            }
        },
        methods: ["GET", "POST", "PUT", "DELETE"],
        credentials: true
    }
});

// 🟢 Логика Socket.io - UPDATED: Use workspace rooms for shared collaboration
io.on('connection', (socket) => {
    console.log('🔌 [Socket.io] New connection:', socket.id);

    socket.on('join', async (workspaceId, acknowledge) => {
        if (workspaceId) {
            await socket.join(String(workspaceId));
            if (typeof acknowledge === 'function') acknowledge({ workspaceId: String(workspaceId) });
            console.log('✅ [Socket.io] User joined workspace room:', workspaceId, 'Socket:', socket.id);
        }
    });

    socket.on('leave', (workspaceId) => {
        if (workspaceId) {
            socket.leave(workspaceId);
            console.log('👋 [Socket.io] User left workspace room:', workspaceId, 'Socket:', socket.id);
        }
    });

    socket.on('disconnect', () => {
        console.log('🔌 [Socket.io] Disconnected:', socket.id);
    });
});

// Middleware для CORS (Express)
app.use(cors({
    origin: (origin, callback) => {
        if (!origin || ALLOWED_ORIGINS.includes(origin) || (origin && origin.endsWith('.vercel.app'))) {
            callback(null, true);
        } else {
            callback(null, true);
        }
    },
    credentials: true
}));

app.use(express.json({ limit: '16mb' }));
app.use(express.urlencoded({ extended: true, limit: '10mb' }));

// 🟢 Middleware для проброса IO в запросы
app.use((req, res, next) => {
    req.io = io;
    next();
});

const buildSocketMeta = (req) => ({
    sourceSocketId: req?.headers?.['x-socket-id'] || null,
    sourceClientInstanceId: req?.headers?.['x-client-instance-id'] || null,
    sourceUserId: req?.user?.id ? String(req.user.id) : null
});

// 🟢 HELPER: Smart Emit (Excludes Sender to prevent duplication)
const emitToUser = (req, userId, event, data) => {
    if (!req.io) return;
    const socketId = req.headers['x-socket-id'];
    const payload = (data && typeof data.toJSON === 'function') ? data.toJSON() : data;
    const meta = buildSocketMeta(req);

    if (socketId) {
        req.io.to(userId).except(socketId).emit(event, payload, meta);
    } else {
        req.io.to(userId).emit(event, payload, meta);
    }
};

const emitToAll = (req, userId, event, data) => {
    if (!req.io) return;
    const payload = (data && typeof data.toJSON === 'function') ? data.toJSON() : data;
    const meta = buildSocketMeta(req);
    req.io.to(userId).emit(event, payload, meta);
};

// 🟢 NEW: Emit to workspace room (all members receive update)
const emitToWorkspace = (req, workspaceId, event, data, extraMeta = {}) => {
    if (changeHistory.current?.()?.undo && /^operation_(added|updated|deleted)$/.test(event)) extraMeta = { ...extraMeta, historyReceipt: true };
    if (changeHistory.defer(() => emitToWorkspace(req, workspaceId, event, data, extraMeta))) return;
    if (workspaceId && /^operation_(updated|deleted)$/.test(event)) {
        void teamChatRouter.operationChanged(workspaceId, data?._id || data).catch(error => console.error('[Team chat] Operation refresh failed:', error.message));
    }
    if (!req.io || !workspaceId) return;

    const socketId = req.headers['x-socket-id'];
    const clientInstanceId = req.headers['x-client-instance-id'];
    const payload = (data && typeof data.toJSON === 'function') ? data.toJSON() : data;
    const meta = { ...buildSocketMeta(req), ...extraMeta };

    console.log(`📡 [Socket.io] Emitting '${event}' to workspace:`, {
        workspaceId: String(workspaceId),
        socketId: socketId || null,
        clientInstanceId: clientInstanceId || null
    });

    if (!socketId) {
        console.warn(`⚠️ [Socket.io] Missing X-Socket-ID for '${event}', relying on client anti-echo`, {
            workspaceId: String(workspaceId),
            clientInstanceId: clientInstanceId || null,
            userId: req?.user?.id || null
        });
    }

    if (socketId) {
        // Exclude sender to prevent duplication on their end
        req.io.to(String(workspaceId)).except(socketId).emit(event, payload, meta);
    } else {
        req.io.to(String(workspaceId)).emit(event, payload, meta);
    }
};

const emitEntityEvent = (req, userId, event, data) => {
    const workspaceId = req.user?.currentWorkspaceId || null;
    if (workspaceId) {
        emitToWorkspace(req, workspaceId, event, data);
        return;
    }
    emitToUser(req, userId, event, data);
};

// --- СХЕМЫ (ВОССТАНОВЛЕНЫ ВСЕ) ---
const userSchema = new mongoose.Schema({
    googleId: { type: String, unique: true, sparse: true },
    email: { type: String, required: true },
    name: String,
    avatarUrl: String,
    dashboardLayout: { type: Object, default: {} },
    role: { type: String, default: 'admin' },
    ownerId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', default: null },
    currentWorkspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', default: null }, // 🟢 NEW
    createdAt: { type: Date, default: Date.now }
});
const User = mongoose.model('User', userSchema);

// 🟢 NEW: Workspace Schema (multi-project dashboard system with sharing)
const workspaceSchema = new mongoose.Schema({
    userId: { type: String, required: true, index: true }, // Owner ID
    name: { type: String, required: true },
    thumbnail: { type: String, default: null }, // base64 screenshot
    isDefault: { type: Boolean, default: false },
    createdAt: { type: Date, default: Date.now },

    // 🟢 NEW: Sharing fields
    sharedWith: [{
        userId: { type: String, required: true },
        email: String,
        role: { type: String, enum: ['analyst', 'manager', 'admin'], default: 'analyst' },
        accessibleAccountIds: { type: [String], default: [] },
        sharedAt: { type: Date, default: Date.now }
    }],
    isShared: { type: Boolean, default: false }
});
const Workspace = mongoose.model('Workspace', workspaceSchema);

// 🟢 NEW: WorkspaceInvite Schema (for pending workspace shares)
const workspaceInviteSchema = new mongoose.Schema({
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', required: true },
    invitedBy: { type: String, required: true }, // Owner userId
    invitedEmail: { type: String }, // Optional: null for link-based invites, email for targeted invites
    role: { type: String, enum: ['analyst', 'manager', 'admin'], default: 'analyst' },
    token: { type: String, required: true, unique: true, index: true },
    status: { type: String, enum: ['pending', 'accepted', 'declined', 'expired', 'revoked'], default: 'pending' },
    expiresAt: { type: Date, required: true },
    createdAt: { type: Date, default: Date.now }
});
// Clear any existing model to ensure schema changes are applied
if (mongoose.models.WorkspaceInvite) {
    delete mongoose.models.WorkspaceInvite;
}
const WorkspaceInvite = mongoose.model('WorkspaceInvite', workspaceInviteSchema);

// 🟢 NEW: Invitation Schema
const invitationSchema = new mongoose.Schema({
    email: { type: String, required: true },
    token: { type: String, required: true, unique: true },
    invitedBy: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true },
    role: { type: String, enum: ['full_access', 'timeline_only'], required: true },
    status: { type: String, enum: ['pending', 'accepted', 'expired'], default: 'pending' },
    createdAt: { type: Date, default: Date.now },
    expiresAt: { type: Date, required: true }
});
const Invitation = mongoose.model('Invitation', invitationSchema);

const accountSchema = new mongoose.Schema({
    name: String,
    syncVersion: { type: Number, default: 0 },
    changeHistory: [mongoose.Schema.Types.Mixed],
    order: { type: Number, default: 0 },
    initialBalance: { type: Number, default: 0 },
    isExcluded: { type: Boolean, default: false },
    isDefaultForExpenses: { type: Boolean, default: false },
    isCashRegister: { type: Boolean, default: false },
    taxRegime: { type: String, default: null }, // none | our | simplified (used for cash registers)
    taxPercent: { type: Number, default: null },
    companyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Company', default: null },
    individualId: { type: mongoose.Schema.Types.ObjectId, ref: 'Individual', default: null },
    contractorId: { type: mongoose.Schema.Types.ObjectId, ref: 'Contractor', default: null },
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true }
});
const Account = mongoose.model('Account', accountSchema);

const companySchema = new mongoose.Schema({
    ...require('./business/company-profile.cjs').profileSchema(mongoose),
    name: String,
    order: { type: Number, default: 0 },
    legalForm: { type: String, default: null },          // too | ip | individual | other
    taxRegime: { type: String, default: 'simplified' },
    taxPercent: { type: Number, default: 3 },
    identificationNumber: { type: String, default: null },  // ИИН/БИН
    legalAddress: { type: String, maxlength: 2000 },
    director: { type: String, maxlength: 2000 },
    registrationDate: { type: String, maxlength: 2000 },
    activity: { type: String, maxlength: 2000 },
    registrationStatus: { type: String, maxlength: 2000 },
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true }
});
companySchema.index({ userId: 1, 'onecSync.ref': 1 }, { unique: true, partialFilterExpression: { 'onecSync.ref': { $type: 'string' } } });
const Company = mongoose.model('Company', companySchema);

const individualSchema = new mongoose.Schema({
    name: String,
    order: { type: Number, default: 0 },
    identificationNumber: { type: String, default: null },  // ИИН
    legalForm: { type: String, default: 'individual' },      // individual | ip | too | other
    taxRegime: { type: String, default: 'none' },            // none | our | simplified
    taxPercent: { type: Number, default: 0 },
    defaultProjectId: { type: mongoose.Schema.Types.ObjectId, ref: 'Project', default: null },
    defaultCategoryId: { type: mongoose.Schema.Types.ObjectId, ref: 'Category', default: null },
    defaultProjectIds: [{ type: mongoose.Schema.Types.ObjectId, ref: 'Project' }],
    defaultCategoryIds: [{ type: mongoose.Schema.Types.ObjectId, ref: 'Category' }],
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true }
});
const Individual = mongoose.model('Individual', individualSchema);

const contractorSchema = new mongoose.Schema({
    ...require('./business/company-profile.cjs').profileSchema(mongoose),
    createdVia: String,
    createdBy: String,
    mcpImportId: String,
    name: String,
    order: { type: Number, default: 0 },
    defaultProjectId: { type: mongoose.Schema.Types.ObjectId, ref: 'Project', default: null },
    defaultCategoryId: { type: mongoose.Schema.Types.ObjectId, ref: 'Category', default: null },
    defaultProjectIds: [{ type: mongoose.Schema.Types.ObjectId, ref: 'Project' }],
    defaultCategoryIds: [{ type: mongoose.Schema.Types.ObjectId, ref: 'Category' }],
    // 🟢 NEW: Legal data fields for document generation
    identificationNumber: { type: String, default: null },  // БИН/ИИН
    legalAddress: { type: String, maxlength: 2000 },
    director: { type: String, maxlength: 2000 },
    registrationDate: { type: String, maxlength: 2000 },
    activity: { type: String, maxlength: 2000 },
    registrationStatus: { type: String, maxlength: 2000 },
    contractNumber: { type: String, default: null },        // Номер договора
    contractDate: { type: Date, default: null },            // Дата договора
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true }
});
contractorSchema.index({ userId: 1, 'onecSync.ref': 1 }, { unique: true, partialFilterExpression: { 'onecSync.ref': { $type: 'string' } } });
const Contractor = mongoose.model('Contractor', contractorSchema);

const projectSchema = new mongoose.Schema({
    name: String,
    order: { type: Number, default: 0 },
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true }
});
const Project = mongoose.model('Project', projectSchema);

const categorySchema = new mongoose.Schema({
    createdVia: String,
    createdBy: String,
    mcpImportId: String,
    name: String,
    order: { type: Number, default: 0 },
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true },
    type: { type: String, enum: ['income', 'expense'] },
    color: String,
    icon: String
});
const Category = mongoose.model('Category', categorySchema);
const Subcategory = createSubcategoryModel(mongoose);

const eventSchema = new mongoose.Schema({
    userId: { type: mongoose.Schema.Types.Mixed, required: true, index: true }, // Support both ObjectId and String
    createdBy: { type: String, required: false }, // Track who created this operation
    createdByRole: { type: String, required: false },
    updatedBy: { type: String, required: false },
    updatedByRole: { type: String, required: false },
    syncVersion: { type: Number, default: 0 },
    workspaceId: { type: mongoose.Schema.Types.ObjectId, ref: 'Workspace', index: true },
    createdVia: String,
    updatedVia: String,
    changeHistory: { type: [mongoose.Schema.Types.Mixed], default: undefined },
    mcpRelationLocks: { type: Number, default: 0 },
    date: { type: Date, required: true },
    dateKey: { type: String, required: true, index: true },
    dayOfYear: Number,
    cellIndex: Number,
    type: String,
    amount: Number,
    description: String,
    comment: {type:String,default:'',maxlength:10000},
    taskId: { type:String },

    categoryId: { type: mongoose.Schema.Types.ObjectId, ref: 'Category' },
    subcategoryId: { type: mongoose.Schema.Types.ObjectId, ref: 'Subcategory', default: null },

    accountId: { type: mongoose.Schema.Types.ObjectId, ref: 'Account' },

    companyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Company' },
    individualId: { type: mongoose.Schema.Types.ObjectId, ref: 'Individual' },
    contractorId: { type: mongoose.Schema.Types.ObjectId, ref: 'Contractor' },
    counterpartyIndividualId: { type: mongoose.Schema.Types.ObjectId, ref: 'Individual' },
    counterpartyCompanyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Company', default: null },
    purchaseGroupId: { type: String, default: null, index: true },
    purchasePeerId: { type: mongoose.Schema.Types.ObjectId, ref: 'Event', default: null },
    projectId: { type: mongoose.Schema.Types.ObjectId, ref: 'Project' },
    projectScope: { type: String, enum: ['selected', 'all'], default: 'selected' },
    isTransfer: { type: Boolean, default: false },
    isWithdrawal: { type: Boolean, default: false },
    isClosed: { type: Boolean, default: false },
    relatedEventId: { type: mongoose.Schema.Types.ObjectId, ref: 'Event' },
    destination: String,
    withdrawalRecipient: String,
    transferGroupId: String,
    transferPurpose: { type: String, default: null },
    transferReason: { type: String, default: null },
    fromAccountId: { type: mongoose.Schema.Types.ObjectId, ref: 'Account' },
    toAccountId: { type: mongoose.Schema.Types.ObjectId, ref: 'Account' },
    fromCompanyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Company' },
    toCompanyId: { type: mongoose.Schema.Types.ObjectId, ref: 'Company' },
    fromIndividualId: { type: mongoose.Schema.Types.ObjectId, ref: 'Individual' },
    toIndividualId: { type: mongoose.Schema.Types.ObjectId, ref: 'Individual' },
    excludeFromTotals: { type: Boolean, default: false },
    offsetIncomeId: { type: mongoose.Schema.Types.ObjectId, ref: 'Event', default: null }, // Взаимозачет: ссылка на доход
    categoryIds: [{ type: mongoose.Schema.Types.ObjectId, ref: 'Category' }],
    // Управленческие разбиения по проектам
    parentOpId: { type: mongoose.Schema.Types.ObjectId, ref: 'Event', default: null },
    isSplitChild: { type: Boolean, default: false },
    isSplitParent: { type: Boolean, default: false },
    splitMeta: { type: Array, default: [] }, // [{ projectId, amount }]
    isSalary: { type: Boolean, default: false },
    createdAt: { type: Date, default: Date.now }
});

// 🟢 PERFORMANCE: Индекс для ускорения range-запросов ($gte, $lte)
eventSchema.index({ userId: 1, date: 1 });
// 🚀 PERFORMANCE: Compound index for dateKey queries (critical for /api/events?dateKey=...)
eventSchema.index({ userId: 1, dateKey: 1 });
eventSchema.index({ userId: 1, subcategoryId: 1, date: 1 });

eventSchema.plugin(changeHistory.plugin);
const Event = mongoose.model('Event', eventSchema);
const operationTaskLinks = require('./team-chat/operation-task-link.cjs').createOperationTaskLinks({
    db:() => mongoose.connection.db, Workspace, history:changeHistory,
    publish:(team,event) => teamChatRouter.operationTaskLinked(team,event),
});




// --- CONFIG ---
app.use(session({
    secret: process.env.SESSION_SECRET || 'dev_secret',
    resave: false,
    saveUninitialized: false,
    store: MongoStore.create({
        mongoUrl: DB_URL,
        ttl: 14 * 24 * 60 * 60
    }),
    cookie: { secure: process.env.NODE_ENV === 'production', httpOnly: true, maxAge: 1000 * 60 * 60 * 24 * 7 }
}));

app.use(passport.initialize());
app.use(passport.session());

if (process.env.GOOGLE_CLIENT_ID && process.env.GOOGLE_CLIENT_SECRET) {
    passport.use(new GoogleStrategy({
        clientID: process.env.GOOGLE_CLIENT_ID,
        clientSecret: process.env.GOOGLE_CLIENT_SECRET,
        callbackURL: process.env.GOOGLE_CALLBACK_URL || '/auth/google/callback',
        scope: ['profile', 'email'],
        passReqToCallback: true  // 🟢 NEW: Pass request to callback
    },
        async (req, accessToken, refreshToken, profile, done) => {
            try {
                let user = await User.findOne({ googleId: profile.id });
                if (user) { return done(null, user); }
                else {
                    // 🟢 NEW: Check for invite token in session
                    const inviteToken = req.session?.inviteToken;
                    let role = 'admin';
                    let ownerId = null;

                    if (inviteToken) {
                        const invitation = await Invitation.findOne({ token: inviteToken, status: 'pending' });
                        if (invitation && new Date() <= invitation.expiresAt) {
                            role = invitation.role;
                            ownerId = invitation.invitedBy;
                        }
                    }

                    const newUser = new User({
                        googleId: profile.id,
                        name: profile.displayName,
                        email: profile.emails[0].value,
                        avatarUrl: profile.photos[0] ? profile.photos[0].value : null,
                        role: role,
                        ownerId: ownerId
                    });
                    await newUser.save();

                    // 🟢 Mark invitation as accepted
                    if (inviteToken) {
                        const invitation = await Invitation.findOne({ token: inviteToken, status: 'pending' });
                        if (invitation) {
                            invitation.status = 'accepted';
                            await invitation.save();
                        }
                        delete req.session.inviteToken;
                    }

                    return done(null, newUser);
                }
            } catch (err) { return done(err, null); }
        }
    ));
}

passport.serializeUser((user, done) => { done(null, user.id); });
passport.deserializeUser(async (id, done) => {
    try { const user = await User.findById(id); done(null, user); } catch (err) { done(err, null); }
});

// 🚀 PERFORMANCE: Request-level workspace cache middleware
// This eliminates N+1 workspace queries - each endpoint was calling Workspace.findById!
app.use(async (req, res, next) => {
    if (req.isAuthenticated() && req.user?.currentWorkspaceId) {
        try {
            console.log('💾 [Workspace Cache] Caching workspace for user:', {
                userId: req.user.id,
                currentWorkspaceId: req.user.currentWorkspaceId,
                path: req.path
            });

            req.cachedWorkspace = await Workspace.findById(req.user.currentWorkspaceId).lean();

            if (!req.cachedWorkspace) {
                console.log('⚠️ [Workspace Cache] Workspace not found in DB:', req.user.currentWorkspaceId);
            } else {
                console.log('✅ [Workspace Cache] Workspace cached:', {
                    workspaceId: req.cachedWorkspace._id,
                    name: req.cachedWorkspace.name,
                    isDefault: req.cachedWorkspace.isDefault
                });
            }
        } catch (err) {
            console.error('❌ [Workspace Cache] Error caching workspace:', err);
            // IMPORTANT: Don't break the request if caching fails
            req.cachedWorkspace = null;
        }
    }
    next();
});

// --- HELPERS (ВОССТАНОВЛЕНЫ) ---
const _getDayOfYear = (date) => {
    const start = new Date(date.getFullYear(), 0, 0);
    const diff = (date - start) + ((start.getTimezoneOffset() - date.getTimezoneOffset()) * 60000);
    return Math.floor(diff / 86400000);
};
const _getDateKey = (date) => {
    const year = date.getFullYear();
    const doy = _getDayOfYear(date);
    return `${year}-${doy}`;
};
const _parseDateKey = (dateKey) => {
    if (typeof dateKey !== 'string' || !dateKey.includes('-')) { return new Date(); }
    const [year, doy] = dateKey.split('-').map(Number);
    const date = new Date(year, 0, 1); date.setDate(doy); return date;
};

const findOrCreateEntity = async (model, name, cache, userId) => {
    if (!name || typeof name !== 'string' || name.trim() === '' || !userId) { return null; }
    const trimmedName = name.trim();
    const lowerName = trimmedName.toLowerCase();
    if (cache[lowerName]) { return cache[lowerName]; }
    const escapeRegExp = (string) => { return string.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); };
    const trimmedNameEscaped = escapeRegExp(trimmedName);
    const regex = new RegExp(`^\\s*${trimmedNameEscaped}\\s*$`, 'i');
    const existing = await model.findOne({ name: { $regex: regex }, userId: userId });
    if (existing) { cache[lowerName] = existing._id; return existing._id; }
    try {
        let createData = { name: trimmedName, userId: userId };
        if (model.schema.paths.order) {
            const maxOrderDoc = await model.findOne({ userId: userId }).sort({ order: -1 });
            createData.order = maxOrderDoc ? maxOrderDoc.order + 1 : 0;
        }
        const newEntity = new model(createData);
        await newEntity.save();

        cache[lowerName] = newEntity._id;
        return newEntity._id;
    } catch (err) { return null; }
};

const getFirstFreeCellIndex = async (dateKey, userId, preferredIndex = 0, options = {}) => {
    // The timeline reads both legacy ObjectId and string owners. Allocation must
    // use the same scope, irrespective of project/account/operation filters.
    const owner = String(userId);
    const filter = { dateKey, userId: /^[a-f\d]{24}$/i.test(owner) ? { $in: [owner, new mongoose.Types.ObjectId(owner)] } : userId };
    if (options.excludeId) {
        filter._id = { $ne: options.excludeId };
        filter.parentOpId = { $ne: options.excludeId }; // Split shares are one chip.
    }
    if (options.transferGroupId) filter.transferGroupId = { $ne: options.transferGroupId };
    const events = await Event.find(filter, 'cellIndex');

    const used = new Set([...events.map(e=>Number(e.cellIndex))].filter(Number.isInteger));
    const limit = options.maxCells ?? Infinity;
    const preferred = Number.isInteger(preferredIndex) && preferredIndex >= 0 && preferredIndex < limit ? preferredIndex : 0;
    let idx = preferred;
    while (idx < limit && used.has(idx)) idx++;
    if (idx < limit) return idx;
    for (idx = 0; idx < preferred; idx++) if (!used.has(idx)) return idx;
    throw Object.assign(new Error('На выбранный день нет свободной ячейки таймлайна. Операция не сохранена; выберите другой день.'), { code: 'TIMELINE_DAY_FULL', public: true, statusCode: 409 });
};

const findCategoryByName = async (name, userId) => {
    const regex = new RegExp(`^${name}$`, 'i');
    let cat = await Category.findOne({ name: { $regex: regex }, userId });
    if (!cat) {
        cat = new Category({ name: name, userId });
        await cat.save();
    }
    return cat._id;
};

function isAuthenticated(req, res, next) { if (req.isAuthenticated()) return next(); res.status(401).json({ message: 'Unauthorized' }); }

// 🟢 NEW: Role-based permission middleware
async function canDelete(req, res, next) {
    if (!req.isAuthenticated()) return res.status(401).json({ message: 'Unauthorized' });

    // 🔥 FIX: Use req.workspaceRole instead of req.user.role
    // workspaceRole is set by checkWorkspacePermission middleware
    const userRole = req.workspaceRole || req.user.role || 'analyst';
    const userId = req.user.id;

    // Admin can delete everything
    if (userRole === 'admin') return next();

    // Manager can only delete operations they created
    if (userRole === 'manager') {
        const operationId = req.params.id;
        if (!operationId) {
            return res.status(400).json({ message: 'Operation ID required' });
        }

        try {
            const operation = await Event.findById(operationId);
            if (!operation) {
                return res.status(404).json({ message: 'Operation not found' });
            }

            // Check if this manager created this operation
            if (String(operation.createdBy) === String(userId)) {
                return next(); // Manager owns this operation, allow delete
            }

            return res.status(403).json({
                message: 'Вы можете удалять только свои собственные операции'
            });
        } catch (err) {
            console.error('[canDelete] Error checking operation ownership:', err);
            return res.status(500).json({ message: 'Error checking permissions' });
        }
    }

    // Analysts and other roles cannot delete
    res.status(403).json({ message: 'У вас нет прав на удаление операций' });
}

async function canEdit(req, res, next) {
    if (!req.isAuthenticated()) return res.status(401).json({ message: 'Unauthorized' });

    // 🔥 FIX: Use req.workspaceRole instead of req.user.role
    // workspaceRole is set by checkWorkspacePermission middleware
    const userRole = req.workspaceRole || req.user.role || 'analyst';
    const userId = req.user.id;

    console.log('🔐 [canEdit] Check:', { userRole, userId, opId: req.params.id });

    // Admin can edit everything
    if (userRole === 'admin') {
        console.log('✅ [canEdit] Admin - allowed');
        return next();
    }

    // Manager can only edit operations they created
    if (userRole === 'manager') {
        const operationId = req.params.id;
        if (!operationId) {
            console.log('❌ [canEdit] No operation ID');
            return res.status(400).json({ message: 'Operation ID required' });
        }

        try {
            const operation = await Event.findById(operationId);
            if (!operation) {
                console.log('❌ [canEdit] Operation not found:', operationId);
                return res.status(404).json({ message: 'Operation not found' });
            }

            console.log('🔍 [canEdit] Ownership:', {
                opId: operation._id,
                createdBy: operation.createdBy,
                userId: userId,
                match: String(operation.createdBy) === String(userId)
            });

            // Check if this manager created this operation
            if (String(operation.createdBy) === String(userId)) {
                console.log('✅ [canEdit] Manager owns operation - allowed');
                return next();
            }

            console.log('❌ [canEdit] Manager does NOT own operation - denied');
            return res.status(403).json({
                message: 'Вы можете редактировать только свои собственные операции'
            });
        } catch (err) {
            console.error('❌ [canEdit] Error:', err);
            return res.status(500).json({ message: 'Error checking permissions' });
        }
    }

    // Analysts and other roles cannot edit
    console.log('❌ [canEdit] Analyst/other role - denied');
    res.status(403).json({ message: 'У вас нет прав на редактирование операций' });
}

// 🟢 NEW: Get effective userId (for employees, use ownerId to access admin's data)
function getEffectiveUserId(req) {
    if (!req.user) return null;
    // If user is employee (has ownerId), use admin's ID for data access
    if (req.user.ownerId) return req.user.ownerId;
    // Otherwise use own ID (admin)
    return req.user.id;
}

// 🟢 NEW: Composite User ID for Workspace Isolation
// SMART APPROACH: 
// - Default workspace = original userId (existing data preserved!)
// - Shared workspace = owner's userId (see owner's data)
// - New owned workspaces = composite ID (isolated data)
async function getCompositeUserId(req) {
    if (req.mcpContext) return getWorkspaceStorageUserId(req.cachedWorkspace);
    const realUserId = getEffectiveUserId(req);
    if (!realUserId) {
        console.log('🔍 [getCompositeUserId] No realUserId found');
        return null;
    }

    const currentWorkspaceId = req.user?.currentWorkspaceId;

    if (!currentWorkspaceId) {
        console.log('🔍 [getCompositeUserId] No workspace, returning realUserId:', realUserId);
        return realUserId;
    }

    try {
        // 🚀 PERFORMANCE: Use cached workspace from middleware (eliminates DB query!)
        const workspace = req.cachedWorkspace;
        if (!workspace) {
            console.log('🔍 [getCompositeUserId] No cached workspace, returning realUserId:', realUserId);
            return realUserId;
        }

        console.log('🔍 [getCompositeUserId] Workspace data:', {
            workspaceId: currentWorkspaceId,
            workspaceUserId: workspace.userId,
            realUserId,
            isDefault: workspace.isDefault,
            workspaceName: workspace.name
        });

        // 🔥 Check SHARED workspace FIRST (before isDefault)
        // Critical: shared workspace might also be marked as default
        if (workspace.userId && String(workspace.userId) !== String(realUserId)) {
            console.log('✅ [getCompositeUserId] SHARED workspace detected, using owner ID:', workspace.userId);
            return String(workspace.userId); // Return owner's ID for shared workspace
        }

        // User's own default workspace
        if (workspace.isDefault) {
            console.log('✅ [getCompositeUserId] DEFAULT workspace, using realUserId:', realUserId);
            return realUserId; // Original data preserved
        }

        // New owned non-default workspace - use composite ID for isolation
        const compositeId = `${realUserId}_ws_${currentWorkspaceId}`;
        console.log('✅ [getCompositeUserId] NON-DEFAULT owned workspace, using composite ID:', compositeId);
        return compositeId;
    } catch (err) {
        console.error('❌ [getCompositeUserId] Error:', err);
        return realUserId;
    }
}

function getCurrentWorkspaceActorRole(req) {
    if (req.workspaceRole) return req.workspaceRole;
    if (!req.user) return null;

    const workspace = req.cachedWorkspace;
    if (!workspace) return req.user.role || null;

    if (String(workspace.userId) === String(req.user.id)) {
        return 'admin';
    }

    const share = workspace.sharedWith?.find((item) => String(item.userId) === String(req.user.id));
    return share?.role || req.user.role || null;
}

function normalizeOptionalId(value) {
    if (!value || value === 'null' || value === 'undefined' || value === '') return null;
    if (typeof value === 'object' && value !== null) {
        return value._id ? String(value._id) : null;
    }
    return String(value);
}

function normalizeOptionalIdArray(values) {
    if (!Array.isArray(values)) return [];
    return Array.from(new Set(values.map(normalizeOptionalId).filter(Boolean)));
}

function normalizeEventCategoryFields(data = {}) {
    const normalized = { ...data };
    const hasCategoryId = Object.prototype.hasOwnProperty.call(data, 'categoryId');
    const hasCategoryIds = Object.prototype.hasOwnProperty.call(data, 'categoryIds');

    const categoryId = normalizeOptionalId(data.categoryId);

    if (hasCategoryIds) {
        let categoryIds = normalizeOptionalIdArray(data.categoryIds);

        if (categoryId && !categoryIds.some((id) => String(id) === String(categoryId))) {
            categoryIds = [categoryId, ...categoryIds];
        }

        normalized.categoryId = categoryId;
        normalized.categoryIds = categoryIds.length
            ? categoryIds
            : (categoryId ? [categoryId] : []);

        return normalized;
    }

    if (hasCategoryId) {
        normalized.categoryId = categoryId;
        normalized.categoryIds = categoryId ? [categoryId] : [];
    }

    return normalized;
}

function normalizeComparableEventValue(value) {
    if (value instanceof Date) return value.toISOString();
    if (Array.isArray(value)) return value.map(normalizeComparableEventValue);
    if (value && typeof value === 'object') {
        if (value._id) return String(value._id);
        if (typeof value.toString === 'function') {
            const asString = value.toString();
            if (asString && asString !== '[object Object]') return asString;
        }
    }
    return value ?? null;
}

function hasMeaningfulEventChanges(existingEvent, updatedData = {}) {
    return Object.keys(updatedData).some((key) => {
        const prevValue = normalizeComparableEventValue(existingEvent?.[key]);
        const nextValue = normalizeComparableEventValue(updatedData[key]);
        return JSON.stringify(prevValue) !== JSON.stringify(nextValue);
    });
}

function getWorkspaceStorageUserId(workspace) {
    if (!workspace?.userId) return null;
    const ownerId = String(workspace.userId);
    if (workspace.isDefault) return ownerId;
    return `${ownerId}_ws_${workspace._id}`;
}

const normalizeEntityId = (value) => {
    if (!value) return null;
    if (typeof value === 'object' && value !== null) {
        return value._id ? String(value._id) : null;
    }
    return String(value);
};

async function getManagerAccessibleAccountIds(req) {
    if (req.workspaceRole !== 'manager') return null;

    const workspace = req.cachedWorkspace || await Workspace.findById(req.user?.currentWorkspaceId).lean();
    if (!workspace) return [];

    const share = workspace.sharedWith?.find((item) => String(item.userId) === String(req.user.id));
    if (!share) return [];

    return Array.isArray(share.accessibleAccountIds)
        ? share.accessibleAccountIds.map((id) => String(id))
        : [];
}

async function ensureManagerCanAccessOperationAccounts(req, payload = {}, existingEvent = null) {
    if (req.workspaceRole !== 'manager') return;

    const allowedSet = new Set(await getManagerAccessibleAccountIds(req));
    const effectiveIds = [
        payload.accountId !== undefined ? normalizeEntityId(payload.accountId) : normalizeEntityId(existingEvent?.accountId),
        payload.fromAccountId !== undefined ? normalizeEntityId(payload.fromAccountId) : normalizeEntityId(existingEvent?.fromAccountId),
        payload.toAccountId !== undefined ? normalizeEntityId(payload.toAccountId) : normalizeEntityId(existingEvent?.toAccountId)
    ].filter(Boolean);

    const blockedAccountId = effectiveIds.find((accountId) => !allowedSet.has(accountId));
    if (blockedAccountId) {
        const error = new Error('У менеджера нет доступа к выбранному счету или кассе');
        error.statusCode = 403;
        throw error;
    }
}

// QUICK-only mode: deep/chat/context-packet rebuild is disabled.
function triggerContextPacketRebuildByDates() {
    return;
}

async function prebuildAllContextPacketsOnStartup() {
    return;
}

// --- ROUTES ---
app.get('/auth/dev-login', async (req, res) => {
    if (!FRONTEND_URL.includes('localhost')) { return res.status(403).send('Dev login is allowed only on localhost environment'); }
    try {
        const devEmail = 'developer@local.test';
        let user = await User.findOne({ email: devEmail });
        if (!user) {
            user = new User({
                googleId: 'dev_local_id_999',
                email: devEmail,
                name: 'Разработчик (Local)',
                avatarUrl: 'https://ui-avatars.com/api/?name=Dev+Local&background=0D8ABC&color=fff'
            });
            await user.save();
        }
        req.login(user, (err) => { if (err) return res.status(500).send('Login failed'); res.redirect(FRONTEND_URL); });
    } catch (e) { res.status(500).send(e.message); }
});

// 🟢 UPDATED: Save invite token to session before OAuth
app.get('/auth/google', (req, res, next) => {
    const destination = require('./team-chat/auth-return.cjs').chatAuthReturn(req.query.returnTo, ALLOWED_ORIGINS);
    if (destination) req.session.chatReturnTo = { url: destination, savedAt: Date.now() };
    else delete req.session.chatReturnTo;
    if (req.query.inviteToken) {
        req.session.inviteToken = req.query.inviteToken;
    }
    passport.authenticate('google', { scope: ['profile', 'email'] })(req, res, next);
});

app.get('/auth/google/callback', (req, res, next) => passport.authenticate('google', {
    failureRedirect: `${FRONTEND_URL}/login-failed`,
    keepSessionInfo: !!req.session.mcpOAuth || !!req.session.chatReturnTo,
})(req, res, next), (req, res) => {
    const saved = req.session.chatReturnTo;
    delete req.session.chatReturnTo;
    const destination = saved && Date.now() - saved.savedAt < 30 * 60 * 1000
        ? require('./team-chat/auth-return.cjs').chatAuthReturn(saved.url, ALLOWED_ORIGINS) : null;
    res.redirect(req.session.mcpOAuth?.id ? `/mcp/connect?request=${encodeURIComponent(req.session.mcpOAuth.id)}` : destination || FRONTEND_URL);
});
app.get('/api/auth/me', async (req, res) => {
    try {
        console.log('🔐 [GET /api/auth/me] Authentication check started');
        console.log('🔐 [GET /api/auth/me] Is authenticated:', req.isAuthenticated());
        console.log('🔐 [GET /api/auth/me] Session ID:', req.sessionID?.substring(0, 12) + '...');

        if (!req.isAuthenticated()) {
            console.log('❌ [GET /api/auth/me] No user authenticated');
            return res.status(401).json({ message: 'No user authenticated' });
        }

        const userId = req.user.id;
        console.log('🔐 [GET /api/auth/me] User authenticated:', {
            userId,
            email: req.user.email,
            name: req.user.name,
            currentWorkspaceId: req.user.currentWorkspaceId
        });
        const effectiveUserId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID so admin sees owner's data
        // ❌ REMOVED: const userObjId = new mongoose.Types.ObjectId(effectiveUserId);
        // Composite IDs like "696d554bff8f70383f56896e_ws_697e1729b9464ba0db2b91a3" are NOT valid ObjectIds!

        console.log('🔐 [GET /api/auth/me] Composite user ID:', effectiveUserId);

        // 🟢 NEW: Auto-migration - create default workspace on first login
        let needsDefaultWorkspace = false;

        if (!req.user.currentWorkspaceId) {
            console.log('⚠️ [GET /api/auth/me] No currentWorkspaceId, will create default');
            needsDefaultWorkspace = true;
        } else {
            console.log('🔐 [GET /api/auth/me] Checking workspace access:', req.user.currentWorkspaceId);
            // Check if current workspace exists AND user has access to it
            const currentWorkspace = await Workspace.findOne({
                _id: req.user.currentWorkspaceId,
                $or: [
                    { userId: userId },
                    { 'sharedWith.userId': userId }
                ]
            });
            if (!currentWorkspace) {
                console.log('⚠️ [GET /api/auth/me] Current workspace not found or no access, will create default');
                needsDefaultWorkspace = true;
            } else {
                console.log('✅ [GET /api/auth/me] Current workspace found:', {
                    workspaceId: currentWorkspace._id,
                    name: currentWorkspace.name,
                    isDefault: currentWorkspace.isDefault
                });
            }
        }

        if (needsDefaultWorkspace) {
            console.log('🔄 Creating default workspace for user:', userId);

            // Check if user already has a default workspace
            let defaultWorkspace = await Workspace.findOne({
                userId: userId,
                isDefault: true
            });

            if (!defaultWorkspace) {
                defaultWorkspace = await Workspace.create({
                    userId: userId,
                    name: "Основной проект",
                    isDefault: true
                });
                console.log('✅ Default workspace created:', defaultWorkspace._id);
            } else {
                console.log('✅ Default workspace already exists:', defaultWorkspace._id);
            }

            // Update user with current workspace
            await User.updateOne(
                { _id: userId },
                { $set: { currentWorkspaceId: defaultWorkspace._id } }
            );

            // Update req.user for this request
            req.user.currentWorkspaceId = defaultWorkspace._id;
        }

        // Earliest operation date for this user (used by frontend to cap “all-time” loads)
        const firstEvent = await Event.findOne({ userId: effectiveUserId })
            .sort({ date: 1 })
            .select('date')
            .lean();

        const baseUser = (req.user && typeof req.user.toJSON === 'function') ? req.user.toJSON() : req.user;

        // Determine workspace role and ownership
        let workspaceRole = 'analyst';
        let isWorkspaceOwner = true; // Default: no workspace = owner

        if (req.user.currentWorkspaceId) {
            const ws = await Workspace.findById(req.user.currentWorkspaceId).lean();

            if (ws) {
                const isOwner = String(ws.userId) === String(userId);
                isWorkspaceOwner = isOwner;

                if (isOwner) {
                    workspaceRole = 'admin';
                } else {
                    const share = ws.sharedWith?.find(s => String(s.userId) === String(userId));
                    if (share) workspaceRole = share.role;
                }
            }
        }

        const managerAccessibleAccountIds = (() => {
            if (workspaceRole !== 'manager') return [];
            const ws = req.cachedWorkspace;
            if (!ws) return [];
            const share = ws.sharedWith?.find((item) => String(item.userId) === String(userId));
            return Array.isArray(share?.accessibleAccountIds)
                ? share.accessibleAccountIds.map((id) => String(id))
                : [];
        })();

        console.log('✅ [GET /api/auth/me] Returning user data:', {
            userId,
            effectiveUserId,
            currentWorkspaceId: req.user.currentWorkspaceId,
            workspaceRole,
            isWorkspaceOwner,
            managerAccessibleAccountIdsCount: managerAccessibleAccountIds.length
        });

        res.json({
            ...baseUser,
            id: userId, // 🔥 FIX: Add id field for frontend (baseUser has _id from MongoDB)
            effectiveUserId: effectiveUserId,
            minEventDate: firstEvent ? firstEvent.date : null,
            workspaceRole,
            isWorkspaceOwner,
            managerAccessibleAccountIds
        });
    } catch (err) {
        console.error('❌ [GET /api/auth/me] Error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.post('/api/auth/logout', (req, res, next) => {
    req.logout((err) => {
        if (err) return next(err);
        req.session.destroy((err) => {
            if (err) return res.status(500).json({ message: 'Error' });
            res.clearCookie('connect.sid');
            res.status(200).json({ message: 'Logged out' });
        });
    });
});

// =================================================================
// 🟢 INVITATION SYSTEM ROUTES
// =================================================================

// POST /api/invitations/create - Create invitation
app.post('/api/invitations/create', isAuthenticated, async (req, res) => {
    try {
        const { email, role } = req.body;
        const userId = req.user.id;

        console.log('📧 Invitation request:', { email, role, userId, userRole: req.user.role });

        const user = await User.findById(userId);
        if (user.role !== 'admin') {
            console.log('❌ Not admin:', user.role);
            return res.status(403).json({ message: 'Only admin can invite employees' });
        }

        const existing = await User.findOne({ email });
        if (existing) {
            console.log('❌ User exists:', email);
            return res.status(400).json({ message: 'User with this email already exists' });
        }

        const pending = await Invitation.findOne({ email, status: 'pending' });
        if (pending) {
            console.log('❌ Pending invitation exists:', email);
            return res.status(400).json({ message: 'Invitation already sent to this email' });
        }

        const token = crypto.randomBytes(32).toString('hex');
        const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000);

        const invitation = new Invitation({ email, token, invitedBy: userId, role, expiresAt });
        await invitation.save();

        const inviteUrl = `${FRONTEND_URL}/invite/${token}`;
        console.log('✅ Invitation created:', inviteUrl);
        res.json({ success: true, invitation, inviteUrl });
    } catch (err) {
        console.error('❌ Invitation error:', err);
        res.status(500).json({ message: err.message });
    }
});

// GET /api/invitations/verify/:token
app.get('/api/invitations/verify/:token', async (req, res) => {
    try {
        const invitation = await Invitation.findOne({ token: req.params.token, status: 'pending' })
            .populate('invitedBy', 'name email');

        if (!invitation) {
            return res.status(404).json({ message: 'Invalid or already used invitation' });
        }

        if (new Date() > invitation.expiresAt) {
            invitation.status = 'expired';
            await invitation.save();
            return res.status(400).json({ message: 'Invitation has expired' });
        }

        res.json({ valid: true, email: invitation.email, role: invitation.role, invitedBy: invitation.invitedBy });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// POST /api/invitations/accept
app.post('/api/invitations/accept', isAuthenticated, async (req, res) => {
    try {
        const invitation = await Invitation.findOne({ token: req.body.token, status: 'pending' });
        if (!invitation) {
            return res.status(404).json({ message: 'Invalid or expired invitation' });
        }

        const user = await User.findById(req.user.id);
        user.role = invitation.role;
        user.ownerId = invitation.invitedBy;
        await user.save();

        invitation.status = 'accepted';
        await invitation.save();

        res.json({ success: true, user });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// GET /api/team/members - List team members (admin only)
app.get('/api/team/members', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;

        const user = await User.findById(userId);
        if (user.role !== 'admin') {
            return res.status(403).json({ message: 'Only admin can view team members' });
        }

        // Find all employees
        const members = await User.find({ ownerId: userId })
            .select('name email role createdAt')
            .sort({ createdAt: -1 });

        res.json(members);
    } catch (err) {
        console.error('Error fetching team members:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: PUT /api/team/members/:userId - Update member role
app.put('/api/team/members/:userId', isAuthenticated, async (req, res) => {
    try {
        const adminId = req.user.id;
        const { userId } = req.params;
        const { role } = req.body;

        const admin = await User.findById(adminId);
        if (admin.role !== 'admin') {
            return res.status(403).json({ message: 'Only admin can update roles' });
        }

        // Verify member belongs to this admin
        const member = await User.findOne({ _id: userId, ownerId: adminId });
        if (!member) {
            return res.status(404).json({ message: 'Member not found' });
        }

        // Update role
        member.role = role;
        await member.save();

        res.json({ success: true, member });
    } catch (err) {
        console.error('Error updating member role:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: DELETE /api/team/members/:userId - Remove member
app.delete('/api/team/members/:userId', isAuthenticated, async (req, res) => {
    try {
        const adminId = req.user.id;
        const { userId } = req.params;

        const admin = await User.findById(adminId);
        if (admin.role !== 'admin') {
            return res.status(403).json({ message: 'Only admin can remove members' });
        }

        // Verify member belongs to this admin
        const member = await User.findOne({ _id: userId, ownerId: adminId });
        if (!member) {
            return res.status(404).json({ message: 'Member not found' });
        }

        // Delete user
        await User.deleteOne({ _id: userId });

        res.json({ success: true, message: 'Member removed' });
    } catch (err) {
        console.error('Error removing member:', err);
        res.status(500).json({ message: err.message });
    }
});

// =================================================================
// 🟢 WORKSPACE (MULTI-PROJECT) ROUTES
// =================================================================

// 🟢 Helper to get workspaceId
async function getWorkspaceId(req) {
    if (req.user && req.user.currentWorkspaceId) return req.user.currentWorkspaceId;

    // Fallback: finding first workspace
    const ws = await Workspace.findOne({ userId: req.user.id });
    if (ws) return ws._id.toString();

    return null;
}

// 🟢 Middleware for Workspace Permissions
const checkWorkspacePermission = (allowedRoles) => {
    return async (req, res, next) => {
        try {
            console.log('🔐 [checkWorkspacePermission] Starting permission check, allowedRoles:', allowedRoles);

            if (!req.user) {
                console.log('❌ [checkWorkspacePermission] No user authenticated');
                return res.status(401).json({ message: 'Unauthorized' });
            }

            const workspaceId = await getWorkspaceId(req);
            if (!workspaceId) {
                console.log('❌ [checkWorkspacePermission] No workspace found');
                return res.status(404).json({ message: 'Workspace not found' });
            }

            console.log('🔐 [checkWorkspacePermission] Checking workspace:', workspaceId, 'for user:', req.user.id);

            const workspace = await Workspace.findById(workspaceId);
            if (!workspace) {
                console.log('❌ [checkWorkspacePermission] Workspace not found in DB:', workspaceId);
                return res.status(404).json({ message: 'Workspace not found' });
            }

            console.log('🔐 [checkWorkspacePermission] Workspace data:', {
                name: workspace.name,
                ownerId: workspace.userId,
                currentUserId: req.user.id,
                sharedWith: workspace.sharedWith?.map(s => ({ userId: s.userId, role: s.role }))
            });

            const access = workspaceAccess(workspace, req.user.id);
            if (!access || !allowedRoles.includes(access.role)) return res.status(403).json({ message: 'У вас нет прав на это действие в рабочей области' });
            req.workspaceRole = access.role;
            req.cachedWorkspace = workspace;
            next();
        } catch (err) {
            console.error('❌ [checkWorkspacePermission] Error:', err);
            res.status(500).json({ message: 'Internal Server Error' });
        }
    };
};

// GET /api/workspaces - Get all workspaces for user (owned + shared)
app.get('/api/workspaces', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;

        // Check if current workspace exists AND user has access to it
        let needsDefaultWorkspace = false;

        if (!req.user.currentWorkspaceId) {
            needsDefaultWorkspace = true;
        } else {
            const currentWorkspace = await Workspace.findById(req.user.currentWorkspaceId);

            if (!currentWorkspace) {
                needsDefaultWorkspace = true;
            } else {
                const workspaceUserId = String(currentWorkspace.userId);
                const currentUserId = String(userId);
                const isOwner = workspaceUserId === currentUserId;
                const isSharedWith = currentWorkspace.sharedWith?.some(s => String(s.userId) === currentUserId);

                if (!isOwner && !isSharedWith) {
                    needsDefaultWorkspace = true;
                }
            }
        }

        if (needsDefaultWorkspace) {
            let defaultWorkspace = await Workspace.findOne({
                userId: userId,
                isDefault: true
            });

            if (!defaultWorkspace) {
                defaultWorkspace = await Workspace.create({
                    userId: userId,
                    name: "Основной проект",
                    isDefault: true
                });
            }

            await User.updateOne(
                { _id: userId },
                { $set: { currentWorkspaceId: defaultWorkspace._id } }
            );

            req.user.currentWorkspaceId = defaultWorkspace._id;
        }

        // Get workspaces owned by user
        const owned = await Workspace.find({ userId }).sort({ createdAt: 1 }).lean();

        // Get workspaces shared with user
        const shared = await Workspace.find({
            'sharedWith.userId': userId
        }).sort({ createdAt: 1 }).lean();

        // Format: add isShared flag and role info
        const ownedFormatted = owned.map(ws => ({
            ...ws,
            isShared: false
        }));

        const sharedFormatted = shared.map(ws => {
            const userShare = ws.sharedWith?.find(s => s.userId === userId);
            return {
                ...ws,
                isShared: true,
                role: userShare?.role || 'analyst'
            };
        });

        const result = [...ownedFormatted, ...sharedFormatted];
        console.log('📂 Total workspaces returned:', result.length);

        // Return flat array (owned + shared)
        res.json(result);
    } catch (err) {
        console.error('❌ Error in GET /api/workspaces:', err);
        res.status(500).json({ message: err.message });
    }
});

// POST /api/workspaces - Create new workspace
app.post('/api/workspaces', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { name } = req.body;

        console.log('🆕 [POST /api/workspaces] Creating workspace:', { userId, name });

        if (!name || name.trim() === '') {
            console.log('❌ [POST /api/workspaces] No name provided');
            return res.status(400).json({ message: 'Workspace name is required' });
        }

        const workspace = new Workspace({
            userId,
            name: name.trim(),
            isDefault: false
        });

        await workspace.save();

        console.log('✅ [POST /api/workspaces] Workspace created:', {
            workspaceId: workspace._id,
            name: workspace.name,
            userId: workspace.userId,
            isDefault: workspace.isDefault
        });

        res.status(201).json(workspace);
    } catch (err) {
        console.error('❌ [POST /api/workspaces] Error:', err);
        res.status(500).json({ message: err.message });
    }
});

// PUT /api/workspaces/:id - Rename workspace
app.put('/api/workspaces/:id', isAuthenticated, checkWorkspacePermission(['admin']), async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;
        const { name } = req.body;

        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        workspace.name = name.trim();
        await workspace.save();

        res.json(workspace);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// DELETE /api/workspaces/:id - Delete workspace
app.delete('/api/workspaces/:id', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;

        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        if (workspace.isDefault) {
            return res.status(400).json({ message: 'Cannot delete default workspace' });
        }

        await Workspace.deleteOne({ _id: id });
        res.json({ success: true, message: 'Workspace deleted' });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// POST /api/workspaces/:id/switch - Switch to workspace
app.post('/api/workspaces/:id/switch', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;

        console.log('🔄 [POST /api/workspaces/:id/switch] Switching workspace:', { userId, targetWorkspaceId: id });

        // Check if user owns workspace OR has access via sharing
        const workspace = await Workspace.findOne({
            $or: [
                { _id: id, userId },
                { _id: id, 'sharedWith.userId': userId }
            ]
        });

        if (!workspace) {
            console.log('❌ [POST /api/workspaces/:id/switch] Workspace not found or access denied');
            return res.status(404).json({ message: 'Workspace not found or access denied' });
        }

        const isOwner = String(workspace.userId) === String(userId);
        const sharedRole = workspace.sharedWith?.find(s => String(s.userId) === String(userId))?.role;

        console.log('✅ [POST /api/workspaces/:id/switch] Workspace found:', {
            workspaceId: workspace._id,
            name: workspace.name,
            isOwner,
            sharedRole: sharedRole || 'N/A',
            isDefault: workspace.isDefault
        });

        await User.updateOne({ _id: userId }, { $set: { currentWorkspaceId: id } });

        console.log('✅ [POST /api/workspaces/:id/switch] User currentWorkspaceId updated to:', id);

        res.json({ success: true, workspace });
    } catch (err) {
        console.error('❌ [POST /api/workspaces/:id/switch] Error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: POST /api/workspaces/:id/share - Share workspace with another user
app.post('/api/workspaces/:id/share', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;
        const { email, role } = req.body;

        // Validate input
        if (!email || !role) {
            return res.status(400).json({ message: 'Email and role are required' });
        }

        if (!['analyst', 'manager', 'admin'].includes(role)) {
            return res.status(400).json({ message: 'Invalid role' });
        }

        // Check if user owns this workspace
        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found or you do not have permission' });
        }

        // Find user by email
        const targetUser = await User.findOne({ email });

        if (!targetUser) {
            // Create workspace invite for non-existing user
            const token = crypto.randomBytes(32).toString('hex');
            const expiresAt = new Date(Date.now() + 7 * 24 * 60 * 60 * 1000); // 7 days

            const invite = new WorkspaceInvite({
                workspaceId: id,
                invitedBy: userId,
                invitedEmail: email,
                role,
                token,
                expiresAt
            });

            await invite.save();

            return res.json({
                success: true,
                message: 'Invitation sent',
                inviteUrl: `${process.env.FRONTEND_URL || 'http://localhost:5173'}/workspace-invite/${token}`
            });
        }

        // Check if already shared
        const alreadyShared = workspace.sharedWith?.some(s => s.userId === targetUser.id);
        if (alreadyShared) {
            return res.status(409).json({ message: 'Workspace already shared with this user' });
        }

        // Add to sharedWith array
        workspace.sharedWith = workspace.sharedWith || [];
        workspace.sharedWith.push({
            userId: targetUser.id,
            email: targetUser.email,
            role,
            sharedAt: new Date()
        });
        workspace.isShared = true;

        await workspace.save();

        res.json({
            success: true,
            message: `Workspace shared with ${email}`,
            workspace
        });
    } catch (err) {
        console.error('Share workspace error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: POST /api/workspaces/:id/generate-invite - Generate invite link
app.post('/api/workspaces/:id/generate-invite', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;
        const { role } = req.body;

        // Verify ownership
        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        // Validate role
        if (!['analyst', 'manager', 'admin'].includes(role)) {
            return res.status(400).json({ message: 'Invalid role' });
        }

        // Create invite
        const token = crypto.randomBytes(32).toString('hex');
        const expiresAt = new Date(Date.now() + 30 * 24 * 60 * 60 * 1000); // 30 days

        const invite = new WorkspaceInvite({
            workspaceId: id,
            invitedBy: userId,
            invitedEmail: null, // Link-based, no specific email
            role,
            token,
            expiresAt,
            status: 'pending'
        });

        await invite.save();

        const inviteUrl = `${process.env.FRONTEND_URL || 'http://localhost:5173'}/workspace-invite/${token}`;

        res.json({
            success: true,
            inviteUrl,
            invite
        });
    } catch (err) {
        console.error('Generate invite error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: GET /api/workspaces/:id/invites - Get active invites for workspace
app.get('/api/workspaces/:id/invites', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;

        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        const invites = await WorkspaceInvite.find({
            workspaceId: id,
            status: 'pending'
        }).sort({ createdAt: -1 });

        res.json(invites);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

app.get('/api/workspaces/:id/account-access-options', isAuthenticated, async (req, res) => {
    try {
        const ownerId = req.user.id;
        const { id } = req.params;

        const workspace = await Workspace.findOne({ _id: id, userId: ownerId }).lean();
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        const storageUserId = getWorkspaceStorageUserId(workspace);
        const accounts = await Account.find({ userId: storageUserId }).sort({ order: 1 }).lean();

        res.json(accounts.map((account) => ({
            _id: String(account._id),
            name: account.name,
            isCashRegister: account.isCashRegister === true,
            isExcluded: account.isExcluded === true
        })));
    } catch (err) {
        console.error('Load account access options error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: GET /api/workspace-invite/:token - Get invite details
app.get('/api/workspace-invite/:token', async (req, res) => {
    try {
        const { token } = req.params;

        const invite = await WorkspaceInvite.findOne({
            token,
            status: 'pending'
        }).populate('workspaceId');

        if (!invite) {
            return res.status(404).json({ message: 'Invalid or expired invite' });
        }

        if (new Date() > invite.expiresAt) {
            invite.status = 'expired';
            await invite.save();
            return res.status(400).json({ message: 'Invite has expired' });
        }

        res.json({
            valid: true,
            workspace: invite.workspaceId,
            role: invite.role
        });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: POST /api/workspace-invite/:token/accept - Accept invite
app.post('/api/workspace-invite/:token/accept', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { token } = req.params;

        console.log('📨 [POST /api/workspace-invite/:token/accept] Accepting invite:', { userId, token: token.substring(0, 12) + '...' });

        const invite = await WorkspaceInvite.findOne({
            token,
            status: 'pending'
        });

        if (!invite) {
            console.log('❌ [POST /api/workspace-invite/:token/accept] Invalid invite');
            return res.status(404).json({ message: 'Invalid invite' });
        }

        if (new Date() > invite.expiresAt) {
            console.log('❌ [POST /api/workspace-invite/:token/accept] Invite expired');
            invite.status = 'expired';
            await invite.save();
            return res.status(400).json({ message: 'Invite has expired' });
        }

        console.log('📨 [POST /api/workspace-invite/:token/accept] Invite details:', {
            workspaceId: invite.workspaceId,
            role: invite.role,
            invitedBy: invite.invitedBy
        });

        // Add user to workspace.sharedWith
        const workspace = await Workspace.findById(invite.workspaceId);

        if (!workspace) {
            console.log('❌ [POST /api/workspace-invite/:token/accept] Workspace not found');
            return res.status(404).json({ message: 'Workspace not found' });
        }

        // Check if already shared
        const alreadyShared = workspace.sharedWith?.some(s => s.userId === userId);
        if (!alreadyShared) {
            console.log('📨 [POST /api/workspace-invite/:token/accept] Adding user to workspace.sharedWith');
            workspace.sharedWith = workspace.sharedWith || [];
            workspace.sharedWith.push({
                userId,
                email: req.user.email,
                role: invite.role,
                sharedAt: new Date()
            });
            workspace.isShared = true;
            await workspace.save();
            console.log('✅ [POST /api/workspace-invite/:token/accept] User added to workspace');
        } else {
            console.log('ℹ️ [POST /api/workspace-invite/:token/accept] User already has access');
        }

        // Mark invite as accepted
        invite.status = 'accepted';
        await invite.save();

        // 🟢 Set accepted workspace as current workspace
        await User.updateOne(
            { _id: userId },
            { $set: { currentWorkspaceId: workspace._id } }
        );
        console.log('✅ [POST /api/workspace-invite/:token/accept] User switched to workspace:', workspace._id);

        res.json({
            success: true,
            workspace
        });
    } catch (err) {
        console.error('❌ [POST /api/workspace-invite/:token/accept] Error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: DELETE /api/workspaces/:workspaceId/share/:userId - Revoke access
app.delete('/api/workspaces/:workspaceId/share/:userId', isAuthenticated, async (req, res) => {
    try {
        const ownerId = req.user.id;
        const { workspaceId, userId } = req.params;

        const workspace = await Workspace.findOne({ _id: workspaceId, userId: ownerId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        workspace.sharedWith = workspace.sharedWith.filter(s => s.userId !== userId);
        if (workspace.sharedWith.length === 0) {
            workspace.isShared = false;
        }

        await workspace.save();

        res.json({ success: true });
    } catch (err) {
        console.error('Revoke access error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: PATCH /api/workspaces/:workspaceId/members/:userId/role - Update member role
app.patch('/api/workspaces/:workspaceId/members/:userId/role', isAuthenticated, async (req, res) => {
    try {
        const ownerId = req.user.id;
        const { workspaceId, userId } = req.params;
        const { role } = req.body;

        // Validate role
        if (!['analyst', 'manager', 'admin'].includes(role)) {
            return res.status(400).json({ message: 'Invalid role' });
        }

        const workspace = await Workspace.findOne({ _id: workspaceId, userId: ownerId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found or you are not the owner' });
        }

        // Find and update the user's role
        const share = workspace.sharedWith.find(s => s.userId === userId);
        if (!share) {
            return res.status(404).json({ message: 'User not found in workspace' });
        }

        share.role = role;
        if (role === 'manager' && !Array.isArray(share.accessibleAccountIds)) {
            share.accessibleAccountIds = [];
        }
        await workspace.save();

        res.json({ success: true, share });
    } catch (err) {
        console.error('Update role error:', err);
        res.status(500).json({ message: err.message });
    }
});

app.patch('/api/workspaces/:workspaceId/members/:userId/account-access', isAuthenticated, async (req, res) => {
    try {
        const ownerId = req.user.id;
        const { workspaceId, userId } = req.params;
        const { accessibleAccountIds } = req.body;

        if (!Array.isArray(accessibleAccountIds)) {
            return res.status(400).json({ message: 'accessibleAccountIds must be an array' });
        }

        const workspace = await Workspace.findOne({ _id: workspaceId, userId: ownerId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found or you are not the owner' });
        }

        const share = workspace.sharedWith.find((item) => item.userId === userId);
        if (!share) {
            return res.status(404).json({ message: 'User not found in workspace' });
        }

        if (share.role !== 'manager') {
            return res.status(400).json({ message: 'Account access can only be configured for managers' });
        }

        const storageUserId = getWorkspaceStorageUserId(workspace);
        const workspaceAccounts = await Account.find({ userId: storageUserId }).select('_id').lean();
        const existingIds = new Set(workspaceAccounts.map((account) => String(account._id)));
        const normalizedIds = [...new Set(accessibleAccountIds.map((id) => String(id)).filter(Boolean))];
        const invalidIds = normalizedIds.filter((id) => !existingIds.has(id));

        if (invalidIds.length > 0) {
            return res.status(400).json({ message: 'Some accounts are not part of this workspace' });
        }

        share.accessibleAccountIds = normalizedIds;
        await workspace.save();

        res.json({
            success: true,
            share: {
                userId: share.userId,
                role: share.role,
                accessibleAccountIds: share.accessibleAccountIds
            }
        });
    } catch (err) {
        console.error('Update manager account access error:', err);
        res.status(500).json({ message: err.message });
    }
});

// 🟢 NEW: DELETE /api/workspace-invites/:inviteId - Revoke invite link
app.delete('/api/workspace-invites/:inviteId', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { inviteId } = req.params;

        // Find the invite first
        const invite = await WorkspaceInvite.findById(inviteId);
        if (!invite) {
            return res.status(404).json({ message: 'Invite not found' });
        }

        // Verify that the user owns the workspace that this invite is for
        const workspace = await Workspace.findOne({ _id: invite.workspaceId, userId });
        if (!workspace) {
            return res.status(403).json({ message: 'You do not have permission to revoke this invite' });
        }

        invite.status = 'revoked';
        await invite.save();

        res.json({ success: true });
    } catch (err) {
        console.error('Revoke invite error:', err);
        res.status(500).json({ message: err.message });
    }
});

// POST /api/workspaces/:id/thumbnail - Save workspace thumbnail
app.post('/api/workspaces/:id/thumbnail', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { id } = req.params;
        const { thumbnail } = req.body;

        const workspace = await Workspace.findOne({ _id: id, userId });
        if (!workspace) {
            return res.status(404).json({ message: 'Workspace not found' });
        }

        workspace.thumbnail = thumbnail;
        await workspace.save();
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});

// =================================================================
// 🟢 REFERENCE DATA ENDPOINTS (with employee support)
// =================================================================
app.get('/api/accounts', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED: Use composite ID (async)
        const query = { userId };
        const data = await Account.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/companies', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED (async)
        const query = { userId };
        const data = await Company.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/contractors', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED (async)
        const query = { userId };
        const data = await Contractor.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/projects', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED (async)
        const query = { userId };
        const data = await Project.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

// 🟢 NEW: POST /api/projects - Create new project
app.post('/api/projects', isAuthenticated, async (req, res) => {
    try {
        const { name, description, color, order } = req.body;
        const userId = await getCompositeUserId(req);

        // Validation
        if (!name || name.trim() === '') {
            return res.status(400).json({ error: 'Project name is required' });
        }

        // Check for duplicate name
        const existing = await Project.findOne({
            userId,
            name: name.trim()
        });

        if (existing) {
            return res.status(409).json({ error: 'Project with this name already exists' });
        }

        // Determine order (auto-increment if not provided)
        let projectOrder = order;
        if (projectOrder === undefined || projectOrder === null) {
            const maxOrder = await Project.findOne({ userId })
                .sort({ order: -1 })
                .select('order');
            projectOrder = (maxOrder?.order || 0) + 1;
        }

        const newProject = new Project({
            userId,
            name: name.trim(),
            description: description?.trim() || '',
            color: color || null,
            order: projectOrder
        });

        await newProject.save();

        // Emit socket event to other clients
        emitToWorkspace(req, req.user.currentWorkspaceId, 'entity:added', {
            entityType: 'project',
            data: newProject
        });

        res.status(201).json(newProject);
    } catch (error) {
        console.error('Create project error:', error);
        res.status(500).json({ error: 'Failed to create project' });
    }
});

// 🟢 NEW: PUT /api/projects/:id - Update project
app.put('/api/projects/:id', isAuthenticated, async (req, res) => {
    try {
        const { id } = req.params;
        const { name, description, color, order } = req.body;
        const userId = await getCompositeUserId(req);

        const project = await Project.findOne({ _id: id, userId });

        if (!project) {
            return res.status(404).json({ error: 'Project not found' });
        }

        // Validate name uniqueness (if changing name)
        if (name && name !== project.name) {
            const duplicate = await Project.findOne({
                userId,
                name: name.trim(),
                _id: { $ne: id }
            });

            if (duplicate) {
                return res.status(409).json({ error: 'Project with this name already exists' });
            }

            project.name = name.trim();
        }

        if (description !== undefined) project.description = description.trim();
        if (color !== undefined) project.color = color;
        if (order !== undefined) project.order = order;

        await project.save();

        // Emit socket event to other clients
        emitToWorkspace(req, req.user.currentWorkspaceId, 'entity:updated', {
            entityType: 'project',
            id,
            data: project
        });

        res.json(project);
    } catch (error) {
        console.error('Update project error:', error);
        res.status(500).json({ error: 'Failed to update project' });
    }
});

// 🟢 NEW: DELETE /api/projects/:id - Delete project
app.delete('/api/projects/:id', isAuthenticated, changeHistory.wrapHandler(async (req, res) => {
    try {
        const { id } = req.params;
        const { deleteOperations } = req.query;
        const userId = await getCompositeUserId(req);
        const workspaceId = req.user.currentWorkspaceId || null;

        const project = await Project.findOne({ _id: id, userId });

        if (!project) {
            return res.status(404).json({ error: 'Project not found' });
        }

        let relatedOps = await Event.find({
            userId,
            projectId: id,
            isDeleted: { $ne: true }
        });
        if (deleteOperations === 'true') relatedOps = await includePurchasePeers(Event, relatedOps, userId);
        else if (relatedOps.some(row=>row.purchaseGroupId && row.isSplitChild))
            return res.status(409).json({message:'Проект используется в распределении связанной покупки. Сначала измените проекты в операции или удалите её вместе с проектом.'});
        const affectedDates = relatedOps.map((op) => op?.date).filter(Boolean);
        const relatedOpIds = relatedOps.map((op) => op?._id).filter(Boolean);
        let deletedOpsCount = 0;

        if (deleteOperations === 'true') {
            if (relatedOpIds.length > 0) {
                await Event.deleteMany({ _id: { $in: relatedOpIds } });
                deletedOpsCount = relatedOpIds.length;
            }
        } else if (relatedOpIds.length > 0) {
            // Default behavior for inline delete: keep operations and only nullify project binding.
            await Event.updateMany({ userId, projectId: id }, { projectId: null });
        }

        await Project.deleteOne({ _id: id, userId });

        if (affectedDates.length > 0) {
            triggerContextPacketRebuildByDates({
                userId,
                workspaceId,
                dates: affectedDates,
                reason: `projects_delete_${deleteOperations === 'true' ? 'delete_ops' : 'nullify_refs'}`
            });
        }

        // Emit socket event to other clients
        emitToWorkspace(req, req.user.currentWorkspaceId, 'entity:deleted', {
            entityType: 'project',
            id
        });

        res.json({ success: true, message: 'Project deleted', deletedOpsCount });
    } catch (error) {
        console.error('Delete project error:', error);
        res.status(500).json({ error: 'Failed to delete project' });
    }
}));

// 🟢 NEW: POST /api/projects/reorder - Bulk update order
app.post('/api/projects/reorder', isAuthenticated, async (req, res) => {
    try {
        const { projects } = req.body; // Array of { _id, order }
        const userId = await getCompositeUserId(req);

        if (!Array.isArray(projects)) {
            return res.status(400).json({ error: 'Invalid request format' });
        }

        const bulkOps = projects.map(({ _id, order }) => ({
            updateOne: {
                filter: { _id, userId },
                update: { $set: { order } }
            }
        }));

        await Project.bulkWrite(bulkOps);

        // Emit socket event to other clients
        emitToUser(req, userId, 'entity:list_updated', {
            type: 'project'
        });

        res.json({ success: true });
    } catch (error) {
        console.error('Reorder projects error:', error);
        res.status(500).json({ error: 'Failed to reorder projects' });
    }
});

app.get('/api/individuals', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED (async)
        const query = { userId };
        const data = await Individual.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/categories', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🟢 UPDATED (async)
        const query = { userId };
        const data = await Category.find(query).sort({ order: 1 }).lean();
        res.json(data);
    } catch (err) { res.status(500).json({ message: err.message }); }
});



app.get('/api/deals/all', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🔥 FIX
        const deals = await Event.find({
            userId,
            type: 'income',
            $or: [{ totalDealAmount: { $gt: 0 } }, { isDealTranche: true }]
        }).sort({ date: -1 }).lean();
        res.json(deals);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

// =================================================================
// END INVITATION ROUTES
// Cloud and desktop chat share scoped MCP authorization and durable execution.
const cloudChat = new (require('./codex/cloud.cjs').CloudChat)({ db: () => mongoose.connection.db, User, Workspace });
let shuttingDown = false;
async function shutdownServer() {
    if (shuttingDown) return;
    shuttingDown = true;
    // Leave time for persisting the interrupted execution before Render's
    // default 30-second shutdown deadline. Never start another queued job.
    const abort = setTimeout(() => cloudChat.stop(), 25000);
    const force = setTimeout(() => process.exit(1), 29000);
    try {
        await cloudChat.shutdown();
        server.closeAllConnections();
        await new Promise(resolve => server.close(resolve));
        await mongoose.disconnect();
        clearTimeout(abort); clearTimeout(force);
        process.exit(0);
    } catch (error) {
        console.error('[Shutdown]', error.name);
        process.exit(1);
    }
}
process.once('SIGTERM', shutdownServer);
process.once('SIGINT', shutdownServer);
const desktopRouter = require('./codex/router.cjs').createDesktopRouter({
    db: () => mongoose.connection.db, Workspace, isAuthenticated, cloudService: cloudChat, frontendUrl: FRONTEND_URL, allowedOrigins: ALLOWED_ORIGINS, history: changeHistory,
});
app.use('/api/codex', desktopRouter);

app.use('/api/user/appearance-themes', require('./appearance/router.cjs').createAppearanceRouter({
    db: () => mongoose.connection.db, isAuthenticated, frontendUrl: FRONTEND_URL, allowedOrigins: ALLOWED_ORIGINS,
}));

app.use('/api/user/appearance-templates', require('./appearance/templates.cjs').createTemplateRouter({
    db: () => mongoose.connection.db, isAuthenticated, frontendUrl: FRONTEND_URL, allowedOrigins: ALLOWED_ORIGINS, audit: changeHistory,
}));

// Сохранение порядка виджетов
app.put('/api/user/layout', isAuthenticated, async (req, res) => {
    try {
        const userId = req.user.id;
        const { layout } = req.body;
        if (!Array.isArray(layout)) {
            return res.status(400).json({ message: 'Layout must be an array of strings' });
        }
        const user = await User.findByIdAndUpdate(
            userId,
            { dashboardLayout: layout },
            { new: true }
        );
        res.json(user.dashboardLayout);
    } catch (err) {
        res.status(500).json({ message: err.message });
    }
});


// --- SNAPSHOT (FIXED: CLIENT TIMEZONE AWARE) ---
app.get('/api/snapshot', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID so admin sees owner's data
        let now;
        if (req.query.date) {
            now = new Date(req.query.date);
            if (isNaN(now.getTime())) now = new Date();
        } else {
            now = new Date();
        }

        now.setHours(23, 59, 59, 999);

        const retailInd = await Individual.findOne({ userId, name: { $regex: /^(розничные клиенты|розница)$/i } });
        const retailIdObj = retailInd ? retailInd._id : null;

        const aggregationResult = await Event.aggregate([
            { $match: { userId: userId, date: { $lte: now }, $or: [{ purchaseGroupId: null }, { excludeFromTotals: { $ne: true } }] } }, // Paired project roots are represented by their monetary shares.
            {
                $project: {
                    type: 1, amount: 1, isTransfer: 1, purchaseGroupId: 1,
                    transferPurpose: 1, transferReason: 1, isWithdrawal: 1,
                    categoryId: 1, subcategoryId: 1, excludeFromTotals: 1, accountId: 1, fromAccountId: 1, toAccountId: 1,
                    companyId: 1, fromCompanyId: 1, toCompanyId: 1,
                    individualId: 1, fromIndividualId: 1, toIndividualId: 1, counterpartyIndividualId: 1,
                    contractorId: 1, projectId: 1, projectScope: 1,
                    absAmount: { $abs: "$amount" },
                    isSystemWithdrawalTransfer: {
                        $and: [
                            { $or: ["$isTransfer", { $eq: ["$type", "transfer"] }] },
                            { $or: ["$isWithdrawal", { $eq: ["$transferPurpose", "withdrawal"] }, { $and: [
                                { $eq: ["$transferPurpose", "personal"] }, { $eq: ["$transferReason", "personal_use"] }
                            ] }] }
                        ]
                    },
                    isWorkAct: { $ifNull: ["$isWorkAct", false] },
                    isWriteOff: { $and: [{ $eq: ["$type", "expense"] }, { $not: ["$accountId"] }, { $eq: ["$counterpartyIndividualId", retailIdObj] }] }
                }
            },
            {
                $facet: {
                    accounts: [
                        {
                            $project: {
                                impacts: {
                                    $cond: {
                                        if: { $or: ["$isTransfer", { $eq: ["$type", "transfer"] }] },
                                        then: {
                                            $cond: {
                                                if: "$isSystemWithdrawalTransfer",
                                                then: [{ id: "$fromAccountId", val: { $multiply: ["$absAmount", -1] } }],
                                                else: [{ id: "$fromAccountId", val: { $multiply: ["$absAmount", -1] } }, { id: "$toAccountId", val: "$absAmount" }]
                                            }
                                        },
                                        else: { $cond: { if: { $and: ["$accountId", { $eq: ["$isWorkAct", false] }] }, then: [{ id: "$accountId", val: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } }], else: [] } }
                                    }
                                }
                            }
                        },
                        { $unwind: "$impacts" }, { $match: { "impacts.id": { $ne: null } } }, { $group: { _id: "$impacts.id", total: { $sum: "$impacts.val" } } }
                    ],
                    companies: [
                        {
                            $project: {
                                impacts: {
                                    $cond: {
                                        if: { $or: ["$isTransfer", { $eq: ["$type", "transfer"] }] },
                                        then: {
                                            $cond: {
                                                if: "$isSystemWithdrawalTransfer",
                                                then: [{ id: "$fromCompanyId", val: { $multiply: ["$absAmount", -1] } }],
                                                else: [{ id: "$fromCompanyId", val: { $multiply: ["$absAmount", -1] } }, { id: "$toCompanyId", val: "$absAmount" }]
                                            }
                                        },
                                        else: { $cond: { if: { $or: ["$isWriteOff", "$isWorkAct"] }, then: [], else: [{ id: "$companyId", val: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } }] } }
                                    }
                                }
                            }
                        },
                        { $unwind: "$impacts" }, { $match: { "impacts.id": { $ne: null } } }, { $group: { _id: "$impacts.id", total: { $sum: "$impacts.val" } } }
                    ],
                    individuals: [
                        {
                            $project: {
                                impacts: {
                                    $cond: {
                                        if: { $or: ["$isTransfer", { $eq: ["$type", "transfer"] }] },
                                        then: {
                                            $cond: {
                                                if: "$isSystemWithdrawalTransfer",
                                                then: [{ id: "$fromIndividualId", val: { $multiply: ["$absAmount", -1] } }],
                                                else: [{ id: "$fromIndividualId", val: { $multiply: ["$absAmount", -1] } }, { id: "$toIndividualId", val: "$absAmount" }]
                                            }
                                        },
                                        else: { $cond: { if: "$isWriteOff", then: [], else: [{ id: "$individualId", val: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } }, { id: { $cond: ["$purchaseGroupId", null, "$counterpartyIndividualId"] }, val: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } }] } }
                                    }
                                }
                            }
                        },
                        { $unwind: "$impacts" }, { $match: { "impacts.id": { $ne: null } } }, { $group: { _id: "$impacts.id", total: { $sum: "$impacts.val" } } }
                    ],
                    contractors: [
                        { $match: { isTransfer: { $ne: true }, type: { $ne: 'transfer' }, isWriteOff: false, isWorkAct: false, contractorId: { $ne: null } } },
                        { $group: { _id: "$contractorId", total: { $sum: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } } } }
                    ],
                    projects: [
                        { $match: { isTransfer: { $ne: true }, type: { $ne: 'transfer' }, isWriteOff: false, isWorkAct: false, $or: [{ projectId: { $ne: null } }, { projectScope: 'all' }] } },
                        { $group: { _id: { $cond: [{ $eq: ['$projectScope', 'all'] }, '__all_projects__', '$projectId'] }, total: { $sum: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } } } }
                    ],
                    subcategories: subcategorySnapshotFacet(),
                    categories: [
                        { $match: { isTransfer: { $ne: true }, type: { $ne: 'transfer' }, isWriteOff: false, categoryId: { $ne: null } } },
                        { $group: { _id: "$categoryId", income: { $sum: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", 0] } }, expense: { $sum: { $cond: [{ $eq: ["$type", "expense"] }, "$absAmount", 0] } }, total: { $sum: { $cond: [{ $eq: ["$type", "income"] }, "$absAmount", { $multiply: ["$absAmount", -1] }] } } } }
                    ]
                }
            }
        ]);

        const results = aggregationResult[0];
        const accountBalances = {}; const companyBalances = {}; const individualBalances = {}; const contractorBalances = {}; const projectBalances = {}; const categoryTotals = {}; const subcategoryTotals = {};

        results.accounts.forEach(item => { const id = item._id.toString(); if (accountBalances[id] === undefined) accountBalances[id] = 0; accountBalances[id] += item.total; });
        results.companies.forEach(item => companyBalances[item._id.toString()] = item.total);
        results.individuals.forEach(item => individualBalances[item._id.toString()] = item.total);
        results.contractors.forEach(item => contractorBalances[item._id.toString()] = item.total);
        results.projects.forEach(item => projectBalances[item._id.toString()] = item.total);
        results.categories.forEach(item => { categoryTotals[item._id.toString()] = { income: item.income, expense: item.expense, total: item.total }; });

        (results.subcategories || []).forEach(item => { subcategoryTotals[String(item._id)] = { income: item.income, expense: item.expense, transfers: item.transfers, total: item.total }; });
        res.json({ timestamp: now, subcategoryTotals, totalBalance: 0, accountBalances, companyBalances, individualBalances, contractorBalances, projectBalances, categoryTotals });
    } catch (err) { res.status(500).json({ message: err.message }); }
});

// --- EVENTS ROUTES ---
const mergeLegacyInterCompanyTransfers = (events = []) => {
    const passthrough = [];
    const groupedLegacy = new Map();

    events.forEach((event) => {
        const hasGroup = !!event?.transferGroupId;
        const isModernTransfer = event?.isTransfer === true || event?.type === 'transfer';

        if (!hasGroup || isModernTransfer) {
            passthrough.push(event);
            return;
        }

        if (!groupedLegacy.has(event.transferGroupId)) {
            groupedLegacy.set(event.transferGroupId, []);
        }
        groupedLegacy.get(event.transferGroupId).push(event);
    });

    groupedLegacy.forEach((items, groupId) => {
        if (!Array.isArray(items) || items.length !== 2) {
            passthrough.push(...items);
            return;
        }

        const outgoing = items.find(item => Number(item?.amount) < 0 || item?.type === 'expense');
        const incoming = items.find(item => Number(item?.amount) > 0 || item?.type === 'income');

        if (!outgoing || !incoming) {
            passthrough.push(...items);
            return;
        }

        const absAmount = Math.max(
            Math.abs(Number(outgoing.amount) || 0),
            Math.abs(Number(incoming.amount) || 0)
        );

        passthrough.push({
            ...incoming,
            _id: incoming._id,
            _id2: outgoing._id,
            type: 'transfer',
            isTransfer: true,
            transferPurpose: incoming.transferPurpose || outgoing.transferPurpose || 'inter_company',
            amount: absAmount,
            fromAccountId: outgoing.accountId || outgoing.fromAccountId || null,
            toAccountId: incoming.accountId || incoming.toAccountId || null,
            fromCompanyId: outgoing.companyId || outgoing.fromCompanyId || null,
            toCompanyId: incoming.companyId || incoming.toCompanyId || null,
            fromIndividualId: outgoing.individualId || outgoing.fromIndividualId || null,
            toIndividualId: incoming.individualId || incoming.toIndividualId || null,
            categoryId: incoming.categoryId || outgoing.categoryId || null,
            subcategoryId: incoming.subcategoryId || outgoing.subcategoryId || null,
            projectScope: incoming.projectScope === 'all' || outgoing.projectScope === 'all' ? 'all' : 'selected',
            projectId: incoming.projectId || outgoing.projectId || null,
            accountId: null,
            companyId: null,
            individualId: null,
            description: incoming.description || outgoing.description || 'Межкомпанийский перевод',
            transferGroupId: groupId,
            cellIndex: Math.min(
                Number.isFinite(Number(outgoing.cellIndex)) ? Number(outgoing.cellIndex) : 0,
                Number.isFinite(Number(incoming.cellIndex)) ? Number(incoming.cellIndex) : 0
            ),
            date: incoming.date || outgoing.date,
            dateKey: incoming.dateKey || outgoing.dateKey,
            dayOfYear: incoming.dayOfYear || outgoing.dayOfYear
        });
    });

    passthrough.sort((a, b) => {
        const dateA = new Date(a?.date || 0).getTime();
        const dateB = new Date(b?.date || 0).getTime();
        if (dateA !== dateB) return dateA - dateB;

        const cellA = Number.isFinite(Number(a?.cellIndex)) ? Number(a.cellIndex) : 0;
        const cellB = Number.isFinite(Number(b?.cellIndex)) ? Number(b.cellIndex) : 0;
        if (cellA !== cellB) return cellA - cellB;

        const createdA = new Date(a?.createdAt || 0).getTime();
        const createdB = new Date(b?.createdAt || 0).getTime();
        return createdA - createdB;
    });

    return passthrough;
};

app.get('/api/events/all-for-export', isAuthenticated, async (req, res) => {
    try {
        const userId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID
        // 🟢 PERFORMANCE: .lean() used
        const events = await Event.find({ userId: userId })
            .lean()
            .sort({ date: 1 })
            .populate('accountId companyId contractorId counterpartyCompanyId counterpartyIndividualId projectId categoryId categoryIds subcategoryId individualId fromAccountId toAccountId fromCompanyId toCompanyId fromIndividualId toIndividualId');
        res.json(mergeLegacyInterCompanyTransfers(events));
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/deals/all', isAuthenticated, async (req, res) => {
    try {
    } catch (err) { res.status(500).json({ message: err.message }); }
});

app.get('/api/events', isAuthenticated, async (req, res) => {
    try {
        const { dateKey, day, startDate, endDate } = req.query;
        const userId = await getCompositeUserId(req); // 🟢 UPDATED: Use composite ID (async)

        // 🔥 CRITICAL: Support both ObjectId and String for userId (legacy data)
        let userIdQuery;
        try {
            // Try to convert to ObjectId if it's a valid ObjectId string
            if (typeof userId === 'string' && /^[0-9a-fA-F]{24}$/.test(userId)) {
                userIdQuery = { $in: [userId, new mongoose.Types.ObjectId(userId)] };
            } else {
                userIdQuery = userId;
            }
        } catch {
            userIdQuery = userId;
        }

        let query = { userId: userIdQuery };

        if (dateKey) {
            query.dateKey = dateKey;
        } else if (day) {
            query.dayOfYear = parseInt(day, 10);
        } else if (startDate && endDate) {
            query.date = {
                $gte: new Date(startDate),
                $lte: new Date(endDate)
            };
        } else {
            return res.status(400).json({ message: 'Missing required parameter: dateKey, day, or startDate/endDate' });
        }

        // 🟢 PERFORMANCE: .lean() используется для возврата простых объектов без накладных расходов Mongoose
        const events = await Event.find(query)
            .lean()
            .populate('accountId companyId contractorId counterpartyCompanyId counterpartyIndividualId projectId categoryId categoryIds subcategoryId individualId fromAccountId toAccountId fromCompanyId toCompanyId fromIndividualId toIndividualId')
            .sort({ date: 1 });

        res.json(events);
    } catch (err) { res.status(500).json({ message: err.message }); }
});

const purchaseService = createPurchaseService({ Event, Account, Company, Individual, Project, Category, Subcategory,
    ensureAccess: ensureManagerCanAccessOperationAccounts, validateSubcategory: validateEventSubcategory,
    dateKeyOf: _getDateKey, dayOfYearOf: _getDayOfYear, auditEntry: mcpAuditEntry });
function publishPurchase(req, result) {
    const previousIds = new Set(result.previous.map(row => String(row._id)));
    for (const operation of result.operations) emitToWorkspace(req, req.user.currentWorkspaceId,
        previousIds.has(String(operation._id)) ? 'operation_updated' : 'operation_added', operation,
        { affectedDateKeys: [...new Set([...result.previous.map(row => row.dateKey), operation.dateKey])] });
    for (const id of result.deletedIds) emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_deleted', id);
    return { ...result.primary.toObject(), linkedOperations: result.operations.map(row => row.toObject()), deletedOperationIds: result.deletedIds };
}
app.post('/api/events', isAuthenticated, checkWorkspacePermission(['admin', 'manager']), captureMcpHandler('create', async (req, res) => {
    try {
        let data = normalizeProjectScope(normalizeEventCategoryFields(req.body));
        if (data.type === 'transfer') {
            const scopeId = await getCompositeUserId(req);
            data = await normalizeTransferData(data, { findAccount: id => Account.findOne({ _id: id, ...(req.mcpContext?.scope || { userId: scopeId }) }) });
        }
        delete data.changeHistory; delete data.createdVia; delete data.updatedVia; delete data.mcpRelationLocks;
        const userId = await getCompositeUserId(req); // 🟢 UPDATED: Use composite ID (async)
        if (data.purchaseGroupId || data.purchasePeerId) return res.status(400).json({ message: 'Связь расхода и дохода создаётся только системой.' });
        await validateEventSubcategory(data, null, { Subcategory, userId: req.mcpContext?.scope?.userId || userId });
        await ensureManagerCanAccessOperationAccounts(req, data);
        const taskBindingChanged = await operationTaskLinks.prepare(req, data);
        let date, dateKey, dayOfYear;

        // 🟢 FIX: TRUST CLIENT DATEKEY IF PROVIDED!
        if (data.date) {
            date = new Date(data.date);
            if (data.dateKey) {
                dateKey = data.dateKey;
                const parts = dateKey.split('-');
                if (parts.length === 2) {
                    dayOfYear = parseInt(parts[1], 10);
                } else {
                    dayOfYear = _getDayOfYear(date);
                }
            } else {
                dateKey = _getDateKey(date);
                dayOfYear = _getDayOfYear(date);
            }
        }
        else if (data.dateKey) {
            dateKey = data.dateKey;
            date = _parseDateKey(dateKey);
            dayOfYear = _getDayOfYear(date);
        }
        else if (data.dayOfYear) {
            dayOfYear = data.dayOfYear;
            const year = new Date().getFullYear();
            date = new Date(year, 0, 1);
            date.setDate(dayOfYear);
            dateKey = _getDateKey(date);
        }
        else {
            return res.status(400).json({ message: 'Missing date info' });
        }

        if (data.purchaseAccountId) {
            const result = await withDaySlotLock(userId, dateKey, () => purchaseService.save(req, userId, {...data, date}));
            if (taskBindingChanged) await operationTaskLinks.sync(req, result.primary);
            return res.status(201).json(publishPurchase(req, result));
        }
        const newEvent = await withRelatedOperationGuard(Event, userId, data, () => withDaySlotLock(userId, dateKey, async () => {
            let cellIndex;
            if (data.isSplitChild) {
                const parent = await Event.findOne({ _id: data.parentOpId, userId, dateKey, isSplitParent: true });
                if (!parent || !Number.isInteger(parent.cellIndex)) {
                    throw new Error('Не найден родитель разбиения для указанного дня');
                }
                cellIndex = parent.cellIndex;
            } else {
                cellIndex = await getFirstFreeCellIndex(dateKey, userId, data.cellIndex, req.mcpContext ? { maxCells: 32 } : {});
            }
            const newEvent = new Event({
                ...data,
                ...(req.mcpContext ? { _id: req.mcpContext.operationId, createdVia: 'mcp', changeHistory: [mcpAuditEntry(req, null, data, 0)] } : {}),
                syncVersion: 0,
                cellIndex,
                date,
                dateKey,
                dayOfYear,
                userId,
                createdBy: req.user.id, // Track real user who created this operation
                createdByRole: getCurrentWorkspaceActorRole(req),
                workspaceId: req.user.currentWorkspaceId // 🟢 NEW
            });

            console.log('📝 [POST /api/events] Creating operation:', {
                userId,
                createdBy: req.user.id,
                workspaceId: req.user.currentWorkspaceId,
                userRole: req.user.role
            });

            await newEvent.save();
            return newEvent;
        }));

        await newEvent.populate(['accountId', 'companyId', 'contractorId', 'counterpartyCompanyId', 'counterpartyIndividualId', 'projectId', 'categoryId', 'categoryIds', 'subcategoryId', 'individualId', 'fromAccountId', 'toAccountId', 'fromCompanyId', 'toCompanyId', 'fromIndividualId', 'toIndividualId']);
        if (taskBindingChanged) await operationTaskLinks.sync(req, newEvent);

        triggerContextPacketRebuildByDates({
            userId,
            workspaceId: req.user.currentWorkspaceId || null,
            dates: [newEvent.date],
            reason: 'event_created'
        });

        emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_added', newEvent);

        res.status(201).json(newEvent);
    } catch (err) {
        if (req.mcpContext && err.code === 'TIMELINE_DAY_FULL') throw err;
        const statusCode = err.statusCode || 400;
        res.status(statusCode).json({ message: err.message });
    }
}));

app.post('/api/intercompany-purchases', isAuthenticated, checkWorkspacePermission(['admin', 'manager']), (req, res, next) => {
    if (!req.body.purchaseAccountId) return res.status(400).json({ message: 'Выберите счёт второй компании.' });
    return mcpEventHandlers.create(req, res, next);
});
// 🟢 UPDATED: Use canEdit middleware
app.put('/api/events/:id', checkWorkspacePermission(['admin', 'manager']), canEdit, captureMcpHandler('update', async (req, res) => {
    try {
        const { id } = req.params;
        const userId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID for shared workspaces
        const rawUpdatedData = { ...req.body };
        let updatedData = normalizeEventCategoryFields(rawUpdatedData);
        const actorRole = getCurrentWorkspaceActorRole(req);

        // 🔥 CRITICAL: Support both ObjectId and String for userId (same as GET endpoint)
        let userIdQuery;
        try {
            if (typeof userId === 'string' && /^[0-9a-fA-F]{24}$/.test(userId)) {
                userIdQuery = { $in: [userId, new mongoose.Types.ObjectId(userId)] };
            } else {
                userIdQuery = userId;
            }
        } catch {
            userIdQuery = userId;
        }

        // Fetch the event to check ownership
        const existingEvent = await Event.findOne({ _id: id, userId: userIdQuery });
        if (!existingEvent) {
            return res.status(404).json({ message: 'Event not found' });
        }
        if ((Object.hasOwn(updatedData, 'purchaseGroupId') && updatedData.purchaseGroupId !== existingEvent.purchaseGroupId) ||
            (Object.hasOwn(updatedData, 'purchasePeerId') && String(updatedData.purchasePeerId || '') !== String(existingEvent.purchasePeerId || '')))
            return res.status(400).json({ message: 'Нельзя изменять связь расхода и дохода.' });
        if (existingEvent.type === 'transfer' || updatedData.type === 'transfer') {
            updatedData = await normalizeTransferData(updatedData, {
                previous: existingEvent.toObject(), findAccount: id => Account.findOne({ _id: id, ...(req.mcpContext?.scope || { userId: userIdQuery }) })
            });
        }
        updatedData = normalizeProjectScope(updatedData, existingEvent);
        const previousDate = existingEvent.date;

        // Check ownership for manager role (req.workspaceRole set by checkWorkspacePermission middleware)
        // Admin has full access, manager only own operations
        if (req.workspaceRole === 'manager') {
            // Manager can only edit their own operations
            if (existingEvent.createdBy && existingEvent.createdBy !== req.user.id) {
                return res.status(403).json({ message: 'Managers can only edit their own operations' });
            }
        }
        // Admin can edit ANY operation (no ownership check)

        await validateEventSubcategory(updatedData, existingEvent, { Subcategory, userId: userIdQuery });
        await ensureManagerCanAccessOperationAccounts(req, updatedData, existingEvent);
        const taskBindingChanged = await operationTaskLinks.prepare(req, updatedData, existingEvent);


        if (updatedData.date) {
            updatedData.date = new Date(updatedData.date);
            if (updatedData.dateKey) {
                const parts = updatedData.dateKey.split('-');
                if (parts.length === 2) {
                    updatedData.dayOfYear = parseInt(parts[1], 10);
                }
            } else {
                updatedData.dateKey = _getDateKey(updatedData.date);
                updatedData.dayOfYear = _getDayOfYear(updatedData.date);
            }
        }
        else if (updatedData.dateKey) {
            updatedData.date = _parseDateKey(updatedData.dateKey);
            updatedData.dayOfYear = _getDayOfYear(updatedData.date);
        }

        if (existingEvent.purchaseGroupId || updatedData.purchaseAccountId) {
            const result = await withDaySlotLock(userId, updatedData.dateKey || existingEvent.dateKey,
                () => purchaseService.save(req, userId, updatedData, existingEvent));
            if (taskBindingChanged) await operationTaskLinks.sync(req, result.primary);
            return res.status(200).json(publishPurchase(req, result));
        }
        // Editing a shared payment can restore explicit project allocations.
        const projectSelectionChanged = Object.prototype.hasOwnProperty.call(updatedData, 'projectId') || Object.prototype.hasOwnProperty.call(updatedData, 'projectIds');
        const rebuildProjectShares = updatedData.projectScope !== 'all' && !existingEvent.isSplitChild &&
            (existingEvent.type === 'income' || existingEvent.type === 'expense') &&
            (projectSelectionChanged || (existingEvent.isSplitParent && Object.prototype.hasOwnProperty.call(updatedData, 'amount')));
        if (rebuildProjectShares) {
            const ids = Object.prototype.hasOwnProperty.call(updatedData, 'projectIds')
                ? normalizeOptionalIdArray(updatedData.projectIds)
                : existingEvent.isSplitParent && !projectSelectionChanged ? existingEvent.splitMeta.map(share => String(share.projectId)) : [updatedData.projectId].filter(Boolean);
            if (ids.length > 1) {
                if (req.historyUndo && Array.isArray(rawUpdatedData.splitMeta)) {
                    const shares = rawUpdatedData.splitMeta;
                    const sum = shares.reduce((total, share) => total + Math.round(Number(share.amount) * 100), 0);
                    if (shares.length !== ids.length || shares.some((share, index) => String(share.projectId) !== String(ids[index]) || !Number.isFinite(Number(share.amount))) || sum !== Math.round(Number(updatedData.amount ?? existingEvent.amount) * 100)) {
                        return res.status(409).json({ message: 'Распределение уже изменено. Отмена не выполнена.' });
                    }
                    updatedData.splitMeta = shares;
                } else updatedData.splitMeta = equalProjectShares(ids, updatedData.amount ?? existingEvent.amount);
                updatedData.projectId = null;
                updatedData.isSplitParent = true;
                updatedData.excludeFromTotals = true;
            } else if (existingEvent.isSplitParent) {
                Object.assign(updatedData, { projectId: ids[0] || null, splitMeta: [], isSplitParent: false, excludeFromTotals: false });
            }
        }

        const comparableUpdatedData = { ...rawUpdatedData };
        if (Object.prototype.hasOwnProperty.call(rawUpdatedData, 'date') || Object.prototype.hasOwnProperty.call(rawUpdatedData, 'dateKey')) {
            comparableUpdatedData.date = updatedData.date;
            comparableUpdatedData.dateKey = updatedData.dateKey;
            comparableUpdatedData.dayOfYear = updatedData.dayOfYear;
        }
        if (Object.prototype.hasOwnProperty.call(rawUpdatedData, 'categoryId')) {
            comparableUpdatedData.categoryId = updatedData.categoryId;
        }
        if (Object.prototype.hasOwnProperty.call(rawUpdatedData, 'categoryIds')) {
            comparableUpdatedData.categoryIds = updatedData.categoryIds;
        }

        const hasActualChanges = hasMeaningfulEventChanges(existingEvent, comparableUpdatedData);

        if (actorRole === 'manager') {
            updatedData.updatedBy = req.user.id;
            updatedData.updatedByRole = 'manager';

            if (
                (!existingEvent.createdByRole || existingEvent.createdByRole !== 'manager') &&
                (!existingEvent.createdBy || String(existingEvent.createdBy) === String(req.user.id))
            ) {
                updatedData.createdBy = req.user.id;
                updatedData.createdByRole = 'manager';
            }
        } else if (hasActualChanges) {
            updatedData.updatedBy = req.user.id;
            updatedData.updatedByRole = actorRole;
        }

        // The server owns the revision. Increment it atomically with the write
        // so HTTP responses and socket messages have the same ordering key.
        delete updatedData.syncVersion;
        delete updatedData.changeHistory; delete updatedData.createdVia; delete updatedData.updatedVia; delete updatedData.mcpRelationLocks;
        const versionGuard = req.mcpContext ? mcpVersionFilter(req.mcpContext.expectedVersion) : {};
        const audit = req.mcpContext && !req.historyUndo ? { $push: { changeHistory: mcpAuditEntry(req, existingEvent, updatedData, req.mcpContext.expectedVersion + 1) } } : {};
        if (req.mcpContext) updatedData.updatedVia = req.historyUndo ? 'history' : 'mcp';
        const targetDateKey = updatedData.dateKey || existingEvent.dateKey;
        const dateChanged = targetDateKey !== existingEvent.dateKey;
        const resolvePosition = !req.historyPositionResolved && !existingEvent.isSplitChild && (dateChanged || (req.mcpContext && Number.isInteger(updatedData.cellIndex) && updatedData.cellIndex !== existingEvent.cellIndex));
        const persistUpdate = async () => {
            if (resolvePosition) {
                const preferred = Number.isInteger(updatedData.cellIndex) ? updatedData.cellIndex : dateChanged ? 0 : existingEvent.cellIndex;
                updatedData.cellIndex = await getFirstFreeCellIndex(targetDateKey, userId, preferred, { excludeId: existingEvent._id, transferGroupId: existingEvent.type === 'transfer' ? existingEvent.transferGroupId : null, maxCells: 32 });
            }
            return Event.findOneAndUpdate(
                { _id: id, userId: userIdQuery, ...versionGuard },
                { $set: updatedData, $inc: { syncVersion: 1 }, ...audit },
                { new: true }
            );
        };
        const updatedEvent = await withRelatedOperationGuard(Event, userIdQuery, [existingEvent, updatedData], () => resolvePosition
            ? withDaySlotLock(userId, targetDateKey, persistUpdate) : persistUpdate());
        if (!updatedEvent) { return res.status(req.mcpContext ? 409 : 404).json({ message: req.mcpContext ? 'Операция изменена. Прочитайте её заново и повторите правку с новой версией.' : 'Not found' }); }
        const allocationChanges = { deletedIds: [], operations: [] };
        if (rebuildProjectShares || (existingEvent.isSplitParent && updatedData.projectScope === 'all')) {
            const children = await Event.find({ userId: userIdQuery, parentOpId: existingEvent._id, isSplitChild: true }).lean();
            const shares = updatedEvent.isSplitParent ? updatedEvent.splitMeta : [];
            for (const share of shares) {
                const previousChild = children.find(child => String(child.projectId) === String(share.projectId));
                const childData = { ...updatedEvent.toObject(), projectScope: 'selected', projectId: share.projectId, amount: share.amount, parentOpId: updatedEvent._id, isSplitParent: false, isSplitChild: true, splitMeta: [], excludeFromTotals: false };
                delete childData._id; delete childData.__v; delete childData.syncVersion;
                const child = previousChild
                    ? await Event.findByIdAndUpdate(previousChild._id, { $set: childData, $inc: { syncVersion: 1 } }, { new: true })
                    : await Event.create(childData);
                await child.populate('projectId categoryId categoryIds subcategoryId accountId');
                allocationChanges.operations.push(child);
                emitToWorkspace(req, req.user.currentWorkspaceId, previousChild ? 'operation_updated' : 'operation_added', child);
            }
            const removed = children.filter(child => !shares.some(share => String(share.projectId) === String(child.projectId)));
            allocationChanges.deletedIds = removed.map(child => String(child._id));
            if (removed.length) await Event.deleteMany({ userId: userIdQuery, _id: { $in: allocationChanges.deletedIds } });
            for (const child of removed) emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_deleted', String(child._id), { affectedDateKeys: [child.dateKey] });
        }
        if (existingEvent.isSplitParent && !rebuildProjectShares && updatedData.projectScope !== 'all' && (Object.hasOwn(updatedData, 'subcategoryId') || Object.hasOwn(updatedData, 'taskId'))) {
            const classification = {};
            if (Object.hasOwn(updatedData, 'subcategoryId')) classification.subcategoryId = updatedData.subcategoryId;
            if (Object.hasOwn(updatedData, 'taskId')) classification.taskId = updatedData.taskId;
            if (Object.prototype.hasOwnProperty.call(updatedData, 'categoryId')) classification.categoryId = updatedData.categoryId;
            if (Object.prototype.hasOwnProperty.call(updatedData, 'categoryIds')) classification.categoryIds = updatedData.categoryIds;
            await Event.updateMany({ userId: userIdQuery, parentOpId: existingEvent._id, isSplitChild: true }, { $set: classification, $inc: { syncVersion: 1 } });
            const children = await Event.find({ userId: userIdQuery, parentOpId: existingEvent._id, isSplitChild: true }).populate('categoryId categoryIds subcategoryId');
            for (const child of children) emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_updated', child);
        }
        await updatedEvent.populate(['accountId', 'companyId', 'contractorId', 'counterpartyCompanyId', 'counterpartyIndividualId', 'projectId', 'categoryId', 'categoryIds', 'subcategoryId', 'individualId', 'fromAccountId', 'toAccountId', 'fromCompanyId', 'toCompanyId', 'fromIndividualId', 'toIndividualId']);
        if (taskBindingChanged) await operationTaskLinks.sync(req, updatedEvent);

        triggerContextPacketRebuildByDates({
            userId,
            workspaceId: req.user.currentWorkspaceId || null,
            dates: [previousDate, updatedEvent.date],
            reason: 'event_updated'
        });

        emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_updated', updatedEvent, {
            affectedDateKeys: [...new Set([_getDateKey(previousDate), updatedEvent.dateKey])]
        });

        res.status(200).json(allocationChanges.deletedIds.length || allocationChanges.operations.length ? { ...updatedEvent.toObject(), allocationChanges } : updatedEvent);
    } catch (err) {
        if (req.mcpContext && err.code === 'TIMELINE_DAY_FULL') throw err;
        const statusCode = err.statusCode || 400;
        res.status(statusCode).json({ message: err.message });
    }
}));

// 🟢 UPDATED: Allow managers to delete their own operations
app.delete('/api/events/:id', checkWorkspacePermission(['admin', 'manager']), canDelete, captureMcpHandler('delete', async (req, res) => {
    try {
        const { id } = req.params;
        const userId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID for shared workspaces

        // 🔥 CRITICAL: Support both ObjectId and String for userId
        let userIdQuery;
        try {
            if (typeof userId === 'string' && /^[0-9a-fA-F]{24}$/.test(userId)) {
                userIdQuery = { $in: [userId, new mongoose.Types.ObjectId(userId)] };
            } else {
                userIdQuery = userId;
            }
        } catch {
            userIdQuery = userId;
        }

        const eventToDelete = await Event.findOne({ _id: id, userId: userIdQuery });

        if (!eventToDelete) {
            return res.status(200).json({ message: 'Already deleted or not found' });
        }

        // Check ownership for manager role (req.workspaceRole set by checkWorkspacePermission middleware)
        // Admin has full access, manager only own operations
        if (req.workspaceRole === 'manager') {
            // Manager can only delete their own operations
            if (eventToDelete.createdBy && eventToDelete.createdBy !== req.user.id) {
                return res.status(403).json({ message: 'Managers can only delete their own operations' });
            }
        }
        if (eventToDelete.purchaseGroupId) {
            const siblings = await Event.find({ userId: userIdQuery, purchaseGroupId: eventToDelete.purchaseGroupId }).lean();
            if (req.workspaceRole === 'manager' && siblings.some(row => row.createdBy && String(row.createdBy) !== String(req.user.id)))
                return res.status(403).json({ message: 'Managers can only delete their own operations' });
            await ensureManagerCanAccessOperationAccounts(req, eventToDelete);
            if (req.mcpContext && Number(eventToDelete.syncVersion || 0) !== req.mcpContext.expectedVersion)
                return res.status(409).json({ message: 'Операция уже изменена. Прочитайте её заново.' });
            const deletedOperationIds = siblings.map(row => String(row._id));
            await Event.deleteMany({ userId: userIdQuery, purchaseGroupId: eventToDelete.purchaseGroupId });
            emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_deleted', String(id),
                { deletedOperationIds, affectedDateKeys: [...new Set(siblings.map(row => row.dateKey))] });
            return res.status(200).json({ ...eventToDelete.toObject(), deletedOperationIds });
        }
        // Proceed with regular delete

        const affectedDates = [eventToDelete.date];
        const deletedOperationIds = [String(eventToDelete._id)];
        // Legacy transfer chips contain two events. Remove the group in one
        // request so one successful half cannot leave a chip behind.
        if (eventToDelete.transferGroupId && req.query?.cascadeTransfer === 'true') {
            const siblings = await Event.find({ transferGroupId: eventToDelete.transferGroupId, userId: userIdQuery })
                .select('_id date createdBy').lean();
            if (req.workspaceRole === 'manager' && siblings.some(row => row.createdBy && String(row.createdBy) !== String(req.user.id))) {
                return res.status(403).json({ message: 'Managers can only delete their own operations' });
            }
            affectedDates.push(...siblings.map(row => row.date).filter(Boolean));
            deletedOperationIds.push(...siblings.map(row => String(row._id)).filter(siblingId => siblingId !== String(id)));
            await Event.deleteMany({ transferGroupId: eventToDelete.transferGroupId, userId: userIdQuery });
        } else {
            if (req.mcpContext) {
                const removed = await Event.findOneAndDelete({ _id: id, userId: userIdQuery, ...mcpVersionFilter(req.mcpContext.expectedVersion) });
                if (!removed) return res.status(409).json({ message: 'Операция изменена. Прочитайте её заново.' });
            } else {
                await Event.deleteOne({ _id: id, userId: userIdQuery });
            }
        }

        // Cascade delete split children if parent
        if (eventToDelete.isSplitParent) {
            const splitChildren = await Event.find({ parentOpId: eventToDelete._id, userId: userIdQuery }).select('_id date').lean();
            affectedDates.push(...splitChildren.map((row) => row?.date).filter(Boolean));
            deletedOperationIds.push(...splitChildren.map(row => String(row._id)));
            await Event.deleteMany({ parentOpId: eventToDelete._id, userId: userIdQuery });
        }

        triggerContextPacketRebuildByDates({
            userId,
            workspaceId: req.user.currentWorkspaceId || null,
            dates: affectedDates,
            reason: 'event_deleted'
        });

        emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_deleted', id, {
            deletedOperationIds,
            affectedDateKeys: [...new Set(affectedDates.map(date => _getDateKey(new Date(date))))]
        });

        res.status(200).json(eventToDelete);
    } catch (err) { res.status(500).json({ message: err.message }); }
}));

app.post('/api/transfers', isAuthenticated, checkWorkspacePermission(['admin', 'manager']), captureMcpHandler('transfer', async (req, res) => {
    try {
        const scopeId = await getCompositeUserId(req);
        req.body = await normalizeTransferData(req.body, { findAccount: id => Account.findOne({ _id: id, ...(req.mcpContext?.scope || { userId: scopeId }) }) });
        await ensureManagerCanAccessOperationAccounts(req, req.body);
    } catch (error) { return res.status(error.statusCode || 400).json({ message: error.message }); }
    const {
        amount, date, dateKey,
        fromAccountId, toAccountId,
        fromCompanyId, toCompanyId,
        fromIndividualId, toIndividualId,
        categoryId, subcategoryId,
        transferPurpose, transferReason
    } = req.body;

    const userId = await getCompositeUserId(req); // 🔥 FIX: Use composite ID

    const safeId = (val) => (val && val !== 'null' && val !== 'undefined' && val !== '') ? val : null;

    try {
        const classification = normalizeEventCategoryFields({ categoryId, subcategoryId });
        const taskBindingChanged = await operationTaskLinks.prepare(req, req.body);
        const projectData = normalizeProjectScope({ projectScope: req.body.projectScope || 'selected', projectId: req.body.projectId || null });
        await validateEventSubcategory(classification, null, { Subcategory, userId });
        let finalDate, finalDateKey, finalDayOfYear;
        if (date) {
            finalDate = new Date(date);
            if (isNaN(finalDate.getTime())) return res.status(400).json({ message: 'Invalid Date format' });

            if (dateKey && typeof dateKey === 'string' && dateKey.includes('-')) {
                finalDateKey = dateKey;
                const [y, d] = dateKey.split('-').map(Number);
                finalDayOfYear = d;
            } else {
                finalDateKey = _getDateKey(finalDate);
                finalDayOfYear = _getDayOfYear(finalDate);
            }
        }
        else { return res.status(400).json({ message: 'Missing date' }); }

        if (isSystemWithdrawal(req.body)) {
            const withdrawalEvent = await withDaySlotLock(userId, finalDateKey, async () => {
                const cellIndex = await getFirstFreeCellIndex(finalDateKey, userId, req.body.cellIndex, req.mcpContext ? { maxCells: 32 } : {});
                const withdrawalEvent = new Event({
                    type: 'transfer', amount: Math.abs(amount),
                    taskId:req.body.taskId, workspaceId:req.user.currentWorkspaceId, comment:req.body.comment || '',
                    isTransfer: true,
                    isWithdrawal: true,
                    accountId: safeId(fromAccountId),
                    companyId: safeId(fromCompanyId),
                    individualId: safeId(fromIndividualId),
                    fromAccountId: safeId(fromAccountId),
                    toAccountId: safeId(toAccountId),
                    fromCompanyId: safeId(fromCompanyId),
                    toCompanyId: safeId(toCompanyId),
                    fromIndividualId: safeId(fromIndividualId),
                    toIndividualId: safeId(toIndividualId),
                    transferPurpose,
                    transferReason: transferReason || null,
                    categoryId: classification.categoryId,
                    subcategoryId: classification.subcategoryId,
                    ...projectData,
                    withdrawalRecipient: req.body.withdrawalRecipient,
                    destination: req.body.destination, description: req.body.description,
                    date: finalDate, dateKey: finalDateKey, dayOfYear: finalDayOfYear, cellIndex, userId,
                    createdBy: req.user.id,
                    createdByRole: getCurrentWorkspaceActorRole(req)
                });
                await withdrawalEvent.save();
                return withdrawalEvent;
            });
            await withdrawalEvent.populate([
                'accountId', 'companyId', 'individualId',
                'fromAccountId', 'toAccountId',
                'fromCompanyId', 'toCompanyId',
                'fromIndividualId', 'toIndividualId', 'categoryId', 'subcategoryId', 'projectId'
            ]);
            if (taskBindingChanged) await operationTaskLinks.sync(req, withdrawalEvent);

            triggerContextPacketRebuildByDates({
                userId,
                workspaceId: req.user.currentWorkspaceId || null,
                dates: [withdrawalEvent.date],
                reason: 'transfer_created'
            });

            emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_added', withdrawalEvent);

            return res.status(201).json(withdrawalEvent);
        }

        const groupId = `tr_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;

        const desc = req.body.description;

        const transferEvent = await withDaySlotLock(userId, finalDateKey, async () => {
            const cellIndex = await getFirstFreeCellIndex(finalDateKey, userId, req.body.cellIndex, req.mcpContext ? { maxCells: 32 } : {});
            const transferEvent = new Event({
                type: 'transfer', amount: Math.abs(amount),
                taskId:req.body.taskId, workspaceId:req.user.currentWorkspaceId, comment:req.body.comment || '',
                fromAccountId: safeId(fromAccountId),
                toAccountId: safeId(toAccountId),
                fromCompanyId: safeId(fromCompanyId),
                toCompanyId: safeId(toCompanyId),
                fromIndividualId: safeId(fromIndividualId),
                toIndividualId: safeId(toIndividualId),
                categoryId: classification.categoryId,
                subcategoryId: classification.subcategoryId,
                    ...projectData,
                isTransfer: true,
                transferPurpose: transferPurpose || 'internal',
                transferReason: transferReason || null,
                transferGroupId: groupId, description: desc,
                date: finalDate, dateKey: finalDateKey, dayOfYear: finalDayOfYear, cellIndex, userId,
                createdBy: req.user.id,
                createdByRole: getCurrentWorkspaceActorRole(req)
            });

            await transferEvent.save();
            return transferEvent;
        });

        await transferEvent.populate(['fromAccountId', 'toAccountId', 'fromCompanyId', 'toCompanyId', 'fromIndividualId', 'toIndividualId', 'categoryId', 'subcategoryId', 'projectId']);
        if (taskBindingChanged) await operationTaskLinks.sync(req, transferEvent);

        triggerContextPacketRebuildByDates({
            userId,
            workspaceId: req.user.currentWorkspaceId || null,
            dates: [transferEvent.date],
            reason: 'transfer_created'
        });

        emitToWorkspace(req, req.user.currentWorkspaceId, 'operation_added', transferEvent);

        res.status(201).json(transferEvent);

    } catch (err) {
        if (req.mcpContext && err.code === 'TIMELINE_DAY_FULL') throw err;
        console.error('[SERVER ERROR] Transfer failed:', err);
        res.status(400).json({ message: err.message });
    }
}));

app.post('/api/import/operations', isAuthenticated, captureMcpHandler('import', async (req, res) => {
    const { operations, selectedRows } = req.body;
    const userId = await getCompositeUserId(req);
    if (!Array.isArray(operations)) { return res.status(400).json({ message: 'Invalid data' }); }
    let rowsToImport = (selectedRows && Array.isArray(selectedRows)) ? operations.filter((_, index) => new Set(selectedRows).has(index)) : operations;
    const caches = { categories: {}, projects: {}, accounts: {}, companies: {}, contractors: {}, individuals: {}, prepayments: {} };
    const createdOps = []; const cellIndexCache = new Map();
    try {
        for (let i = 0; i < rowsToImport.length; i++) {
            const opData = rowsToImport[i];
            if (opData.type === 'transfer' || !opData.date || !opData.amount) continue;
            const date = new Date(opData.date); if (isNaN(date.getTime())) continue;
            const dayOfYear = _getDayOfYear(date); const dateKey = _getDateKey(date);

            const categoryId = await findOrCreateEntity(Category, opData.category, caches.categories, userId);
            let subcategoryId = null;
            if (opData.subcategory) {
                const name = String(opData.subcategory).trim();
                const nameKey = name.toLocaleLowerCase('ru-RU');
                const sub = await require('./utils/subcategories').upsertSharedSubcategory(Subcategory, { userId }, { name, nameKey, userId, workspaceId: req.user.currentWorkspaceId || null });
                subcategoryId = sub._id;
            }
            const projectScope = opData.projectScope === 'all' || opData.project === 'Все проекты' ? 'all' : 'selected';
            const projectId = projectScope === 'all' ? null : await findOrCreateEntity(Project, opData.project, caches.projects, userId);
            const accountId = await findOrCreateEntity(Account, opData.account, caches.accounts, userId);
            const companyId = await findOrCreateEntity(Company, opData.company, caches.companies, userId);
            const individualId = await findOrCreateEntity(Individual, opData.individual, caches.individuals, userId);
            const contractorId = await findOrCreateEntity(Contractor, opData.contractor, caches.contractors, userId);

            let nextCellIndex = cellIndexCache.has(dateKey) ? cellIndexCache.get(dateKey) : await getFirstFreeCellIndex(dateKey, userId);
            cellIndexCache.set(dateKey, nextCellIndex + 1);
            createdOps.push({
                date,
                dayOfYear,
                dateKey,
                cellIndex: nextCellIndex,
                type: opData.type,
                amount: opData.amount,
                categoryId,
                subcategoryId,
                projectScope,
                projectId,
                accountId,
                companyId,
                individualId,
                contractorId,
                isTransfer: false,
                userId,
                createdBy: req.user.id,
                createdByRole: getCurrentWorkspaceActorRole(req)
            });
        }
        if (createdOps.length > 0) {
            const insertedDocs = await Event.insertMany(createdOps);
            triggerContextPacketRebuildByDates({
                userId,
                workspaceId: req.user.currentWorkspaceId || null,
                dates: insertedDocs.map((doc) => doc?.date).filter(Boolean),
                reason: 'operations_imported'
            });
            emitToWorkspace(req, req.user.currentWorkspaceId, 'operations_imported', insertedDocs.length);
            res.status(201).json(insertedDocs);
        }
        else { res.status(200).json([]); }
    } catch (err) { res.status(500).json({ message: 'Import error', details: err.message }); }
}));

const generateCRUD = (model, path, emitEventName = null) => {
    if (!emitEventName) {
        if (model === Account) emitEventName = 'account';
        else if (model === Company) emitEventName = 'company';
        else if (model === Individual) emitEventName = 'individual';
        else if (model === Contractor) emitEventName = 'contractor';
        else if (model === Project) emitEventName = 'project';
        else if (model === Category) emitEventName = 'category';
    }

    app.get(`/api/${path}`, isAuthenticated, async (req, res) => {
        try {
            const userId = await getCompositeUserId(req);

            let query = model.find({ userId: userId }).sort({ _id: 1 });
            if (model.schema.paths.order) { query = query.sort({ order: 1 }); }
            if (path === 'contractors' || path === 'individuals') {
                query = query.populate('defaultProjectId').populate('defaultCategoryId').populate('defaultProjectIds').populate('defaultCategoryIds');
            }

            res.json(await query);
        } catch (err) { res.status(500).json({ message: err.message }); }
    });

    const TOO_PATTERN = /(^|[^a-zA-Zа-яА-Я0-9])т\.?\s*о\.?\s*о([^a-zA-Zа-яА-Я0-9]|$)/i;
    const IP_PATTERN = /(^|[^a-zA-Zа-яА-Я0-9])и\.?\s*п([^a-zA-Zа-яА-Я0-9]|$)/i;
    const normalizeCompanyTaxRegime = (value) => (value === 'our' ? 'our' : 'simplified');
    const normalizeIndividualTaxRegime = (value) => {
        if (value === 'our') return 'our';
        if (value === 'simplified') return 'simplified';
        return 'none';
    };
    const detectCompanyLegalForm = (name) => {
        const sourceName = String(name || '').trim();
        if (IP_PATTERN.test(sourceName)) return 'ip';
        if (TOO_PATTERN.test(sourceName)) return 'too';
        return require('./business/onec/profile-fields.cjs').detectLegalForm(sourceName) || 'other';
    };
    const getDefaultCompanyTaxPercent = (name, regime) => {
        const normalizedRegime = normalizeCompanyTaxRegime(regime);
        if (normalizedRegime === 'our') {
            const sourceName = String(name || '').trim();
            if (IP_PATTERN.test(sourceName)) return 10;
            if (TOO_PATTERN.test(sourceName)) return 20;
            return 20;
        }
        return 3;
    };
    const getDefaultIndividualTaxPercent = (regime) => {
        const normalizedRegime = normalizeIndividualTaxRegime(regime);
        if (normalizedRegime === 'our') return 10;
        if (normalizedRegime === 'simplified') return 3;
        return 0;
    };

    app.post(`/api/${path}`, isAuthenticated, captureMcpEntityHandler(path, async (req, res) => {
        try {
            const userId = await getCompositeUserId(req);
            const workspaceId = req.user.currentWorkspaceId || null;

            let createData = { ...req.body, userId };
            if (path === 'companies' || path === 'contractors') { Object.assign(createData, require('./business/company-profile.cjs').profileInput(req.body)); delete createData.onecSync; delete createData.profileVersion; }
            delete createData.createdVia; delete createData.createdBy; delete createData.mcpImportId;
            if (req.mcpContext?.importId) Object.assign(createData, { _id: req.mcpContext.entityId, createdVia: 'mcp', createdBy: req.user.id, mcpImportId: req.mcpContext.importId });

            // 🟢 Add workspaceId if schema supports it
            if (model.schema.paths.workspaceId && workspaceId) {
                createData.workspaceId = workspaceId;
            }

            if (model.schema.paths.order) {
                const maxOrderDoc = await model.findOne({ userId: userId }).sort({ order: -1 });
                createData.order = maxOrderDoc ? maxOrderDoc.order + 1 : 0;
            }

            // 🟢 Account-specific fields (including companyId/individualId for linking)
            if (path === 'accounts') {
                createData = require('./utils/invoicePolicy.cjs').accountFlag(createData);
                if (createData.isDefaultForExpenses && getCurrentWorkspaceActorRole(req) !== 'admin') return res.status(403).json({ message: 'Счета по умолчанию настраивает администратор.' });
                createData.initialBalance = req.body.initialBalance || 0;
                createData.syncVersion = 0;
                createData.changeHistory = [];
                createData.companyId = req.body.companyId || null;
                createData.individualId = req.body.individualId || null;
                createData.isExcluded = req.body.isExcluded || false; // 🟢 Added isExcluded
                createData.isCashRegister = req.body.isCashRegister || false; // 🟢 Added isCashRegister
                createData.taxRegime = req.body.taxRegime || null;
                createData.taxPercent = (req.body.taxPercent != null && req.body.taxPercent !== '')
                    ? Number(req.body.taxPercent)
                    : null;

                if (!Number.isFinite(createData.taxPercent)) {
                    createData.taxPercent = null;
                }
            }

            if (path === 'contractors' || path === 'individuals') {
                createData.defaultProjectId = req.body.defaultProjectId || null;
                createData.defaultCategoryId = req.body.defaultCategoryId || null;
            }

            if (path === 'contractors' || path === 'companies') {
                for (const field of ['identificationNumber', 'legalAddress', 'director', 'registrationDate', 'activity', 'registrationStatus']) {
                    if (req.body[field] != null && typeof req.body[field] !== 'string') throw new Error('Некорректные реквизиты компании');
                    createData[field] = req.body[field]?.trim().slice(0, 2000) || null;
                }
                if (createData.identificationNumber && !/^\d{12}$/.test(createData.identificationNumber)) throw new Error('БИН/ИИН должен содержать 12 цифр');
            }

            if (path === 'companies') {
                const normalizedName = String(req.body.name || '').trim();
                const normalizedRegime = normalizeCompanyTaxRegime(req.body.taxRegime);
                createData.name = normalizedName;
                createData.legalForm = req.body.legalForm || detectCompanyLegalForm(normalizedName);
                createData.taxRegime = normalizedRegime;

                if (req.body.taxPercent != null && req.body.taxPercent !== '') {
                    const parsedPercent = Number(req.body.taxPercent);
                    createData.taxPercent = Number.isFinite(parsedPercent)
                        ? parsedPercent
                        : getDefaultCompanyTaxPercent(normalizedName, normalizedRegime);
                } else {
                    createData.taxPercent = getDefaultCompanyTaxPercent(normalizedName, normalizedRegime);
                }
            }

            if (path === 'individuals') {
                const normalizedName = String(req.body.name || '').trim();
                const normalizedRegime = normalizeIndividualTaxRegime(req.body.taxRegime);
                createData.name = normalizedName;
                createData.identificationNumber = req.body.identificationNumber || null;
                createData.legalForm = req.body.legalForm || 'individual';
                createData.taxRegime = normalizedRegime;

                if (req.body.taxPercent != null && req.body.taxPercent !== '') {
                    const parsedPercent = Number(req.body.taxPercent);
                    createData.taxPercent = Number.isFinite(parsedPercent)
                        ? parsedPercent
                        : getDefaultIndividualTaxPercent(normalizedRegime);
                } else {
                    createData.taxPercent = getDefaultIndividualTaxPercent(normalizedRegime);
                }
            }

            const newItem = new model(createData);
            const savedItem = await newItem.save();

            if (emitEventName) {
                emitEntityEvent(req, userId, emitEventName + '_added', savedItem);
            }

            res.status(201).json(savedItem);
        } catch (err) { res.status(400).json({ message: err.message }); }
    }));
};

const generateBatchUpdate = (model, path, emitEventName = null) => {
    if (!emitEventName) {
        if (model === Account) emitEventName = 'account';
        else if (model === Company) emitEventName = 'company';
        else if (model === Individual) emitEventName = 'individual';
        else if (model === Contractor) emitEventName = 'contractor';
        else if (model === Project) emitEventName = 'project';
        else if (model === Category) emitEventName = 'category';
    }

    app.put(`/api/${path}/batch-update`, isAuthenticated, async (req, res) => {
        try {
            const items = req.body; const userId = await getCompositeUserId(req);
            if (model === Account) {
                // Validate the whole batch before starting any writes.
                const normalized = items.map(item => require('./utils/invoicePolicy.cjs').accountFlag(item));
                if (getCurrentWorkspaceActorRole(req) !== 'admin') {
                    const previous = await model.find({ _id: { $in: items.map(item => item._id) }, userId }).lean();
                    const flags = new Map(previous.map(item => [String(item._id), !!item.isDefaultForExpenses]));
                    if (normalized.some(item => Object.hasOwn(item, 'isDefaultForExpenses') && flags.has(String(item._id)) && item.isDefaultForExpenses !== flags.get(String(item._id)))) return res.status(403).json({ message: 'Счета по умолчанию настраивает администратор.' });
                }
            }
            const updatePromises = items.map(item => {
                const updateData = { ...item }; delete updateData._id; delete updateData.userId;
                if (model === Company || model === Contractor) {
                    delete updateData.profileVersion; delete updateData.onecSync; delete updateData.workspaceId;
                    Object.assign(updateData, require('./business/company-profile.cjs').profileInput(updateData));
                    return model.findOneAndUpdate({ _id: item._id, userId }, { $set: updateData, $inc: { profileVersion: 1 } }, { new: true, runValidators: true });
                }
                if (model === Account) {
                    Object.assign(updateData, require('./utils/invoicePolicy.cjs').accountFlag(updateData));
                    delete updateData.syncVersion; delete updateData.changeHistory; delete updateData.__v;
                    delete updateData.workspaceId;
                    return model.findOneAndUpdate({ _id: item._id, userId }, { $set: updateData, $inc: { syncVersion: 1 } }, { new: true });
                }
                return model.findOneAndUpdate({ _id: item._id, userId: userId }, updateData, { new: true });
            });
            await Promise.all(updatePromises);
            let query = model.find({ userId: userId });
            if (model.schema.paths.order) query = query.sort({ order: 1 });
            if (path === 'contractors' || path === 'individuals') query = query.populate('defaultProjectId').populate('defaultCategoryId').populate('defaultProjectIds').populate('defaultCategoryIds');
            if (path === 'credits') { query = query.populate('contractorId').populate('individualId').populate('projectId').populate('categoryId'); }

            const updatedList = await query;

            if (emitEventName) {
                emitEntityEvent(req, userId, emitEventName + '_list_updated', updatedList);
            }

            res.status(200).json(updatedList);
        } catch (err) { res.status(400).json({ message: err.message }); }
    });
};

const generateDeleteWithCascade = (model, path, foreignKeyField, emitEventName = null) => {
    if (!emitEventName) {
        if (model === Account) emitEventName = 'account';
        else if (model === Company) emitEventName = 'company';
        else if (model === Individual) emitEventName = 'individual';
        else if (model === Contractor) emitEventName = 'contractor';
        else if (model === Project) emitEventName = 'project';
        else if (model === Category) emitEventName = 'category';
    }

    app.delete(`/api/${path}/:id`, isAuthenticated, changeHistory.wrapHandler(async (req, res) => {
        try {
            const { id } = req.params; const { deleteOperations } = req.query; const userId = await getCompositeUserId(req);
            const deletedEntity = await model.findOneAndDelete({ _id: id, userId });
            if (!deletedEntity) { return res.status(404).json({ message: 'Entity not found' }); }

            let deletedOpsCount = 0;
            let opsDeleted = false;
            const affectedDates = [];
            const workspaceId = req.user.currentWorkspaceId || null;
            const loadRelatedOps = async () => {
                if (foreignKeyField === 'accountId') {
                    return Event.find({ userId, $or: [{ accountId: id }, { fromAccountId: id }, { toAccountId: id }] });
                }
                if (foreignKeyField === 'companyId') {
                    return Event.find({ userId, $or: [{ companyId: id }, { fromCompanyId: id }, { toCompanyId: id }] });
                }
                if (foreignKeyField === 'individualId') {
                    return Event.find({ userId, $or: [{ individualId: id }, { counterpartyIndividualId: id }, { fromIndividualId: id }, { toIndividualId: id }] });
                }
                return Event.find({ userId, [foreignKeyField]: id });
            };

            if (deleteOperations === 'true') {
                const relatedOps = await includePurchasePeers(Event, await loadRelatedOps(), userId);
                affectedDates.push(...relatedOps.map((op) => op?.date).filter(Boolean));

                const idsToDelete = relatedOps.map(op => op._id);
                if (idsToDelete.length > 0) {
                    await Event.deleteMany({ _id: { $in: idsToDelete } });
                    deletedOpsCount = idsToDelete.length;
                    opsDeleted = true;
                    if (req.io) idsToDelete.forEach(opId => emitToUser(req, userId, 'operation_deleted', opId));
                }

            } else {
                const relatedOps = await loadRelatedOps();
                affectedDates.push(...relatedOps.map((op) => op?.date).filter(Boolean));

                let update = { [foreignKeyField]: null };
                if (foreignKeyField === 'accountId') { await Event.updateMany({ userId, accountId: id }, { accountId: null }); await Event.updateMany({ userId, fromAccountId: id }, { fromAccountId: null }); await Event.updateMany({ userId, toAccountId: id }, { toAccountId: null }); }
                else if (foreignKeyField === 'companyId') { await Event.updateMany({ userId, companyId: id }, { companyId: null }); await Event.updateMany({ userId, fromCompanyId: id }, { fromCompanyId: null }); await Event.updateMany({ userId, toCompanyId: id }, { toCompanyId: null }); }
                else if (foreignKeyField === 'individualId') {
                    await Event.updateMany({ userId, individualId: id }, { individualId: null });
                    await Event.updateMany({ userId, counterpartyIndividualId: id }, { counterpartyIndividualId: null });
                    await Event.updateMany({ userId, fromIndividualId: id }, { fromIndividualId: null });
                    await Event.updateMany({ userId, toIndividualId: id }, { toIndividualId: null });
                }
                else await Event.updateMany({ userId, [foreignKeyField]: id }, update);
            }

            if (affectedDates.length > 0) {
                triggerContextPacketRebuildByDates({
                    userId,
                    workspaceId,
                    dates: affectedDates,
                    reason: `${path}_cascade_${deleteOperations === 'true' ? 'delete_ops' : 'nullify_refs'}`
                });
            }

            if (emitEventName) {
                emitEntityEvent(req, userId, emitEventName + '_deleted', id);
            }

            res.status(200).json({ message: 'Deleted', id, deletedOpsCount });
        } catch (err) { res.status(500).json({ message: err.message }); }
    }));
};

generateCRUD(Account, 'accounts');
generateCRUD(Company, 'companies');
generateCRUD(Individual, 'individuals');
generateCRUD(Contractor, 'contractors');
generateCRUD(Project, 'projects');
generateCRUD(Category, 'categories');
registerSubcategoryRoutes(app, { Subcategory, Category, Event, getCompositeUserId, isAuthenticated, checkWorkspacePermission, emitEntityEvent, captureCreateHandler: captureMcpEntityHandler });
const remoteMcp = require('./mcp/remote.cjs').createRemoteMcp({ db: () => mongoose.connection.db, User, Workspace });
require('./team-chat/plugin-site.cjs').registerPluginSite(app);
app.use(require('./team-chat/mcp.cjs').createChatMcp({ db: () => mongoose.connection.db, Workspace, clientsStore: remoteMcp.provider.clientsStore, origin: remoteMcp.issuer.origin }).router);
app.use(remoteMcp.router);
app.use('/api/business', require('./business/router.cjs').createBusinessRouter({ db: () => mongoose.connection.db, Company, Contractor, Individual, getWorkspaceStorageUserId, isAuthenticated, checkWorkspacePermission, emitEntityEvent }));
registerMcpOperationRoutes(app, { mongoose, audit: changeHistory, User, Workspace, Event, Account, Company, Individual, Contractor, Project, Category, Subcategory, checkWorkspacePermission, canEdit, ensureManagerCanAccessOperationAccounts, emitEntityEvent, handlers: mcpEventHandlers, entityHandlers: mcpEntityHandlers, getTeamChatRouter: () => teamChatRouter, getCodexRouter: () => desktopRouter });
const teamChatRouter = require('./team-chat/router.cjs').createTeamChatRouter({
    db: () => mongoose.connection.db, Workspace, User, getWorkspaceStorageUserId,
    history: changeHistory, frontendUrl: FRONTEND_URL,
    finance: {
        Event, getFirstFreeCellIndex,
        onTaskLinked: (req, event) => emitToWorkspace(req, req.team.workspaceId, 'operation_updated', event),
        onCreated: async (req, events) => {
            for (const event of events) {
                await event.populate(['accountId', 'companyId', 'individualId', 'contractorId', 'counterpartyIndividualId', 'projectId', 'categoryId', 'categoryIds', 'subcategoryId', 'fromAccountId', 'toAccountId', 'fromCompanyId', 'toCompanyId', 'fromIndividualId', 'toIndividualId']);
                emitToWorkspace(req, req.team.workspaceId, 'operation_added', event);
            }
            triggerContextPacketRebuildByDates({ userId: req.team.scope, workspaceId: req.team.workspaceId, dates: events.map(event => event.date), reason: 'chat_operation_created' });
        }
    },
    onTasksChanged: req => emitToWorkspace(req, req.team.workspaceId, 'calendar_changed', { workspaceId: req.team.workspaceId })
});
app.use('/api/team-chat', teamChatRouter);
app.use('/api/change-history', require('./history/router.cjs').createHistoryRouter({mongoose, Event, Workspace, engine:changeHistory, isAuthenticated, handlers:mcpEventHandlers, ensureManagerCanAccessOperationAccounts, getFirstFreeCellIndex, emitToWorkspace, frontendUrl:FRONTEND_URL, allowedOrigins:ALLOWED_ORIGINS}));




generateBatchUpdate(Account, 'accounts');
generateBatchUpdate(Company, 'companies');
generateBatchUpdate(Individual, 'individuals');
generateBatchUpdate(Contractor, 'contractors');
generateBatchUpdate(Project, 'projects');
generateBatchUpdate(Category, 'categories');


generateDeleteWithCascade(Account, 'accounts', 'accountId');
generateDeleteWithCascade(Company, 'companies', 'companyId');
generateDeleteWithCascade(Individual, 'individuals', 'individualId');
generateDeleteWithCascade(Contractor, 'contractors', 'contractorId');
generateDeleteWithCascade(Project, 'projects', 'projectId');
generateDeleteWithCascade(Category, 'categories', 'categoryId');



console.log('⏳ Попытка подключения к MongoDB...');
mongoose.connect(DB_URL, {
    serverSelectionTimeoutMS: 10000, // Timeout after 10 seconds
    socketTimeoutMS: 45000,
})
    .then(async () => {
        console.log('✅ MongoDB подключена.');
        require('./business/reminders.cjs').startReminders({ db: mongoose.connection.db, Workspace });
        teamChatRouter.startPush();
        server.listen(PORT, () => {
            console.log(`✅ Сервер запущен на порту ${PORT}`);
            cloudChat.start();
        });
    })
    .catch(err => {
        console.error('❌ Ошибка подключения к MongoDB:', err.message);
        console.error('👉 Проверьте IP Whitelist в MongoDB Atlas (Network Access). Render использует динамические IP, поэтому нужно разрешить доступ для всех (0.0.0.0/0).');
        process.exit(1);
    });
