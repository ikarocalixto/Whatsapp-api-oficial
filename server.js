const crypto = require("crypto");
const { verificarEstadoOficial } = require("./official-state-guard.cjs");
const express = require("express");
const axios = require("axios");
const cors = require("cors");
const dotenv = require("dotenv");
const path = require("path");
const fs = require("fs");
const { AsyncLocalStorage } = require("async_hooks");
let mysql = null;

try {
  mysql = require("mysql2/promise");
} catch (_error) {
  mysql = null;
}

const envCandidates = [
  process.env.WHATSAPP_ENV_FILE ? path.resolve(process.env.WHATSAPP_ENV_FILE) : null,
  path.resolve(__dirname, ".env"),
  path.resolve(__dirname, "../.env"),
].filter(Boolean);
const resolvedEnvPath = envCandidates.find((candidate) => fs.existsSync(candidate));

dotenv.config(resolvedEnvPath ? { path: resolvedEnvPath } : undefined);

const app = express();
const port = process.env.WHATSAPP_OFFICIAL_PORT || 3010;
const apiVersion = process.env.WHATSAPP_API_VERSION || "v22.0";
const baseUrl = `https://graph.facebook.com/${apiVersion}`;
const appBasePath = normalizeBasePath(process.env.WHATSAPP_OFFICIAL_BASE_PATH || "/");

const phoneNumberId = process.env.WHATSAPP_PHONE_NUMBER_ID;
const accessToken = process.env.WHATSAPP_ACCESS_TOKEN;
const verifyToken = process.env.WHATSAPP_WEBHOOK_VERIFY_TOKEN || "troque-esse-token";
const appSecret = process.env.WHATSAPP_APP_SECRET;
const businessAccountId = process.env.WHATSAPP_BUSINESS_ACCOUNT_ID;

// ── Multi-numero: credenciais por loja (tenant) via AsyncLocalStorage ────
// Cada loja pode ter seu proprio numero/token/app secret na Meta. As funcoes
// de envio leem a credencial "atual" deste contexto; fora de um contexto
// definido (ex.: startup, rotas sem tenant), caem nas constantes globais
// acima — ou seja, uma loja sem credenciais proprias cadastradas continua
// funcionando exatamente como antes.
const waContext = new AsyncLocalStorage();

function currentWaCredentials() {
  return waContext.getStore() || { phoneNumberId, accessToken, appSecret, businessAccountId };
}

function waCredentialsForTenant(tenant) {
  return {
    phoneNumberId: tenant?.whatsapp_phone_number_id || phoneNumberId,
    accessToken: tenant?.whatsapp_access_token || accessToken,
    appSecret: tenant?.whatsapp_app_secret || appSecret,
    businessAccountId: tenant?.whatsapp_business_account_id || businessAccountId,
  };
}
const mysqlHost = process.env.WHATSAPP_MYSQL_HOST || process.env.MYSQL_HOST || "";
const mysqlPort = Number(process.env.WHATSAPP_MYSQL_PORT || process.env.MYSQL_PORT || 3306);
const mysqlDatabase = process.env.WHATSAPP_MYSQL_DATABASE || process.env.MYSQL_DATABASE || "";
const mysqlUser = process.env.WHATSAPP_MYSQL_USER || process.env.MYSQL_USER || "";
const mysqlPassword = process.env.WHATSAPP_MYSQL_PASSWORD || process.env.MYSQL_PASSWORD || "";
const mysqlTablePrefix = process.env.WHATSAPP_MYSQL_TABLE_PREFIX || "wa_";
const queuePollIntervalMs = Number(process.env.WHATSAPP_QUEUE_POLL_INTERVAL_MS || 15000);
const reengagementPollIntervalMs = Number(process.env.WHATSAPP_REENGAGEMENT_POLL_INTERVAL_MS || 300000); // 5 min
const reengagementEnabled = String(process.env.WHATSAPP_REENGAGEMENT_ENABLED || "true").toLowerCase() !== "false";
const wordpressAssistantUrl = process.env.WORDPRESS_ASSISTANT_URL || "";
const wordpressAssistantToken = process.env.WORDPRESS_ASSISTANT_TOKEN || "";
const geminiApiKey = process.env.GEMINI_API_KEY || "";
const geminiModel = process.env.GEMINI_MODEL || "gemini-2.0-flash";
const logs = [];
const messageTracker = [];
let dbPool = null;
let queueWorkerHandle = null;
let reengagementWorkerHandle = null;

const router = express.Router();

app.use(cors());
app.use(
  express.json({
    verify: (req, _res, buf) => {
      req.rawBody = buf;
    },
  })
);

router.use(express.static(path.resolve(__dirname, "public")));

function normalizeBasePath(value) {
  if (!value || value === "/") return "/";

  const cleaned = `/${String(value).trim().replace(/^\/+|\/+$/g, "")}`;
  return cleaned === "/" ? "/" : cleaned;
}

function buildLocalUrl(routePath = "") {
  const normalizedRoute = routePath.startsWith("/") ? routePath : `/${routePath}`;
  return appBasePath === "/" ? `http://localhost:${port}${normalizedRoute}` : `http://localhost:${port}${appBasePath}${normalizedRoute}`;
}

function toMysqlDateTime(value) {
  if (!value) return null;

  if (value instanceof Date && !Number.isNaN(value.getTime())) {
    return value.toISOString().slice(0, 19).replace("T", " ");
  }

  if (typeof value === "number" && Number.isFinite(value)) {
    const ms = value > 9999999999 ? value : value * 1000;
    const date = new Date(ms);
    return Number.isNaN(date.getTime()) ? null : date.toISOString().slice(0, 19).replace("T", " ");
  }

  const stringValue = String(value).trim();
  if (!stringValue) return null;

  if (/^\d+$/.test(stringValue)) {
    const numeric = Number(stringValue);
    if (!Number.isFinite(numeric)) return null;
    const ms = stringValue.length >= 13 ? numeric : numeric * 1000;
    const date = new Date(ms);
    return Number.isNaN(date.getTime()) ? null : date.toISOString().slice(0, 19).replace("T", " ");
  }

  const parsed = new Date(stringValue);
  if (!Number.isNaN(parsed.getTime())) {
    return parsed.toISOString().slice(0, 19).replace("T", " ");
  }

  return null;
}

function addLog(type, message, details = null) {
  logs.unshift({
    id: `${Date.now()}-${Math.random().toString(16).slice(2, 8)}`,
    type,
    message,
    details,
    timestamp: new Date().toISOString(),
  });

  if (logs.length > 200) {
    logs.length = 200;
  }

  void persistRuntimeLog(type, message, details);
}

function getIncomingMessageText(message) {
  return (
    message?.text ||
    message?.buttonReply ||
    message?.listReply ||
    message?.documentCaption ||
    message?.imageCaption ||
    ""
  );
}

function upsertTrackedMessage(entry) {
  if (!entry?.id) return;

  const existingIndex = messageTracker.findIndex((item) => item.id === entry.id);
  const current = existingIndex >= 0 ? messageTracker[existingIndex] : {};
  const next = {
    ...current,
    ...entry,
    updatedAt: new Date().toISOString(),
  };

  if (existingIndex >= 0) {
    messageTracker.splice(existingIndex, 1);
  }

  messageTracker.unshift(next);

  if (messageTracker.length > 200) {
    messageTracker.length = 200;
  }

  void persistTrackedMessage(next);
}

function nowMysql() {
  return new Date().toISOString().slice(0, 19).replace("T", " ");
}

function isMySqlQueueEnabled() {
  return Boolean(mysql && mysqlHost && mysqlDatabase && mysqlUser);
}

function getTableName(name) {
  return `${mysqlTablePrefix}${name}`;
}

async function getDbPool() {
  if (!isMySqlQueueEnabled()) {
    return null;
  }

  if (!dbPool) {
    dbPool = mysql.createPool({
      host: mysqlHost,
      port: mysqlPort,
      database: mysqlDatabase,
      user: mysqlUser,
      password: mysqlPassword,
      waitForConnections: true,
      connectionLimit: 10,
      queueLimit: 0,
      charset: "utf8mb4",
      timezone: "Z",
    });
  }

  return dbPool;
}

async function ensurePersistenceTables() {
  const pool = await getDbPool();
  if (!pool) {
    return false;
  }

  const queueTable = getTableName("queue_jobs");
  const trackerTable = getTableName("message_tracker");
  const logsTable = getTableName("runtime_logs");

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${queueTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      automation_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
      lead_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
      event_name VARCHAR(100) NOT NULL,
      flow_name VARCHAR(191) DEFAULT NULL,
      flow_classification TINYINT NOT NULL DEFAULT 2,
      template_name VARCHAR(191) DEFAULT NULL,
      template_language VARCHAR(20) DEFAULT 'pt_BR',
      template_ref_json LONGTEXT NOT NULL,
      lead_payload_json LONGTEXT NOT NULL,
      context_payload_json LONGTEXT NULL,
      automation_meta_json LONGTEXT NULL,
      scheduled_for DATETIME NOT NULL,
      status VARCHAR(20) NOT NULL DEFAULT 'pending',
      attempts INT NOT NULL DEFAULT 0,
      remote_message_id VARCHAR(191) DEFAULT NULL,
      accepted_status VARCHAR(50) DEFAULT NULL,
      processed_at DATETIME DEFAULT NULL,
      last_error TEXT DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_status_schedule (status, scheduled_for),
      KEY idx_flow (flow_name, flow_classification),
      KEY idx_remote_message (remote_message_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${trackerTable}\` (
      id VARCHAR(191) NOT NULL,
      queue_job_id BIGINT UNSIGNED DEFAULT NULL,
      recipient_id VARCHAR(50) DEFAULT NULL,
      latest_status VARCHAR(50) DEFAULT NULL,
      type VARCHAR(40) DEFAULT NULL,
      template_name VARCHAR(191) DEFAULT NULL,
      api_accepted TINYINT(1) NOT NULL DEFAULT 0,
      accepted_at DATETIME DEFAULT NULL,
      delivered_at DATETIME DEFAULT NULL,
      read_at DATETIME DEFAULT NULL,
      failed_at DATETIME DEFAULT NULL,
      last_webhook_at DATETIME DEFAULT NULL,
      conversation_id VARCHAR(191) DEFAULT NULL,
      pricing_category VARCHAR(50) DEFAULT NULL,
      pricing_billable TINYINT(1) DEFAULT NULL,
      wa_id VARCHAR(50) DEFAULT NULL,
      input_phone VARCHAR(50) DEFAULT NULL,
      metadata_json LONGTEXT NULL,
      errors_json LONGTEXT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_status (latest_status),
      KEY idx_queue_job (queue_job_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  const humanAttendanceTable = getTableName("human_attendance");
  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${humanAttendanceTable}\` (
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) DEFAULT NULL,
      attendant_name VARCHAR(191) DEFAULT NULL,
      taken_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      last_activity DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (phone)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${logsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      type VARCHAR(80) NOT NULL,
      message VARCHAR(255) NOT NULL,
      details_json LONGTEXT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_type_created (type, created_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  // ── Tabela de estado de conversa (intenção, carrinho, verificação) ──────
  const convStateTable = getTableName("conversation_state");
  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${convStateTable}\` (
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) NOT NULL,
      verified_email VARCHAR(191) DEFAULT NULL,
      verified_customer_id INT DEFAULT NULL,
      verified_at DATETIME DEFAULT NULL,
      cart_json LONGTEXT DEFAULT NULL,
      awaiting VARCHAR(60) DEFAULT NULL,
      last_order_id INT DEFAULT NULL,
      context_json LONGTEXT DEFAULT NULL,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (phone, client_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  // ── Tabela de dedup: garante que cada estágio de reengajamento é enviado
  // no máximo uma vez por telefone+tenant (nunca reenviar o mesmo estágio) ──
  const reengagementLogTable = getTableName("reengagement_log");
  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${reengagementLogTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      client_id VARCHAR(100) NOT NULL,
      phone VARCHAR(30) NOT NULL,
      stage_index TINYINT UNSIGNED NOT NULL,
      message_id VARCHAR(191) DEFAULT NULL,
      sent_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      UNIQUE KEY uniq_client_phone_stage (client_id, phone, stage_index),
      KEY idx_phone (phone)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  // ── Tabelas do sistema multi-tenant e IA ────────────────────────────────
  const tenantsTable = getTableName("tenants");
  const agentsTable = getTableName("agents");
  const knowledgeTable = getTableName("knowledge_base");
  const conversationsTable = getTableName("conversations");
  const phoneTenantMapTable = getTableName("phone_tenant_map");
  const leadsCacheTable = getTableName("leads_cache");
  const campaignsTable = getTableName("campaigns");
  const campaignRecipientsTable = getTableName("campaign_recipients");

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${tenantsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      client_id VARCHAR(100) NOT NULL,
      wp_url VARCHAR(255) NOT NULL,
      api_key VARCHAR(255) NOT NULL,
      active TINYINT(1) NOT NULL DEFAULT 1,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      UNIQUE KEY uniq_client_id (client_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${agentsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      name VARCHAR(191) NOT NULL,
      prompt LONGTEXT NOT NULL,
      keywords_json LONGTEXT DEFAULT NULL,
      assigned_domains_json LONGTEXT DEFAULT NULL,
      transfer_keywords_json LONGTEXT DEFAULT NULL,
      transfer_number VARCHAR(30) DEFAULT NULL,
      icon VARCHAR(50) DEFAULT '🤖',
      description VARCHAR(255) DEFAULT NULL,
      active TINYINT(1) NOT NULL DEFAULT 1,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${knowledgeTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      agent_id BIGINT UNSIGNED DEFAULT NULL,
      title VARCHAR(255) NOT NULL,
      content LONGTEXT NOT NULL,
      keywords_json LONGTEXT DEFAULT NULL,
      active TINYINT(1) NOT NULL DEFAULT 1,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_agent (agent_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${conversationsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      client_id VARCHAR(100) NOT NULL,
      phone VARCHAR(30) NOT NULL,
      role VARCHAR(15) NOT NULL,
      message LONGTEXT NOT NULL,
      agent_id BIGINT UNSIGNED DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_phone_client (client_id, phone),
      KEY idx_created (created_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${phoneTenantMapTable}\` (
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) NOT NULL,
      lead_name VARCHAR(191) DEFAULT NULL,
      first_seen DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      last_seen DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (phone),
      KEY idx_client (client_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${leadsCacheTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      client_id VARCHAR(100) NOT NULL,
      phone VARCHAR(30) NOT NULL,
      email VARCHAR(191) DEFAULT NULL,
      name VARCHAR(191) DEFAULT NULL,
      score INT NOT NULL DEFAULT 0,
      stage VARCHAR(50) DEFAULT NULL,
      utm_source VARCHAR(191) DEFAULT NULL,
      utm_medium VARCHAR(191) DEFAULT NULL,
      utm_campaign VARCHAR(191) DEFAULT NULL,
      cart_abandoned TINYINT(1) NOT NULL DEFAULT 0,
      total_orders INT NOT NULL DEFAULT 0,
      last_order_date DATE DEFAULT NULL,
      last_order_product VARCHAR(255) DEFAULT NULL,
      total_spent DECIMAL(10,2) NOT NULL DEFAULT 0,
      days_since_last_purchase INT DEFAULT NULL,
      visited_pages_json LONGTEXT DEFAULT NULL,
      qualification_json LONGTEXT DEFAULT NULL,
      last_synced_at DATETIME DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      UNIQUE KEY uniq_client_phone (client_id, phone),
      KEY idx_score (score),
      KEY idx_stage (stage),
      KEY idx_last_order (last_order_date)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${campaignsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      name VARCHAR(191) NOT NULL,
      client_id VARCHAR(100) DEFAULT NULL,
      description TEXT DEFAULT NULL,
      filter_params_json LONGTEXT NOT NULL DEFAULT '{}',
      message_type VARCHAR(20) NOT NULL DEFAULT 'text',
      message_text TEXT DEFAULT NULL,
      template_name VARCHAR(191) DEFAULT NULL,
      template_language VARCHAR(20) NOT NULL DEFAULT 'pt_BR',
      status VARCHAR(20) NOT NULL DEFAULT 'draft',
      total_in_list INT NOT NULL DEFAULT 0,
      total_sent INT NOT NULL DEFAULT 0,
      total_delivered INT NOT NULL DEFAULT 0,
      total_read INT NOT NULL DEFAULT 0,
      total_failed INT NOT NULL DEFAULT 0,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_client_status (client_id, status)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${campaignRecipientsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      campaign_id BIGINT UNSIGNED NOT NULL,
      client_id VARCHAR(100) NOT NULL,
      phone VARCHAR(30) NOT NULL,
      lead_name VARCHAR(191) DEFAULT NULL,
      status VARCHAR(20) NOT NULL DEFAULT 'pending',
      message_id VARCHAR(191) DEFAULT NULL,
      skip_reason VARCHAR(100) DEFAULT NULL,
      sent_at DATETIME DEFAULT NULL,
      delivered_at DATETIME DEFAULT NULL,
      read_at DATETIME DEFAULT NULL,
      failed_at DATETIME DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      UNIQUE KEY uniq_campaign_phone (campaign_id, phone),
      KEY idx_campaign (campaign_id),
      KEY idx_status (status),
      KEY idx_message_id (message_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  // ── Tabelas do hub de atendimento (atribuição, tags, comentários, foto) ─
  const assignmentsTable = getTableName("conversation_assignments");
  const tagsTable = getTableName("conversation_tags");
  const commentsTable = getTableName("conversation_comments");
  const photosTable = getTableName("conversation_photos");

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${assignmentsTable}\` (
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) DEFAULT NULL,
      attendant_id BIGINT UNSIGNED DEFAULT NULL,
      attendant_name VARCHAR(191) DEFAULT NULL,
      assigned_at DATETIME DEFAULT NULL,
      assigned_by_id BIGINT UNSIGNED DEFAULT NULL,
      assigned_by_name VARCHAR(191) DEFAULT NULL,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      PRIMARY KEY (phone),
      KEY idx_attendant (attendant_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${tagsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) DEFAULT NULL,
      tag VARCHAR(60) NOT NULL,
      color VARCHAR(20) DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      created_by_id BIGINT UNSIGNED DEFAULT NULL,
      created_by_name VARCHAR(191) DEFAULT NULL,
      PRIMARY KEY (id),
      UNIQUE KEY uniq_phone_tag (phone, tag),
      KEY idx_phone (phone)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${commentsTable}\` (
      id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
      phone VARCHAR(30) NOT NULL,
      client_id VARCHAR(100) DEFAULT NULL,
      comment TEXT NOT NULL,
      author_id BIGINT UNSIGNED DEFAULT NULL,
      author_name VARCHAR(191) DEFAULT NULL,
      created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
      PRIMARY KEY (id),
      KEY idx_phone_created (phone, created_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  await pool.query(`
    CREATE TABLE IF NOT EXISTS \`${photosTable}\` (
      phone VARCHAR(30) NOT NULL,
      photo_url VARCHAR(500) DEFAULT NULL,
      updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      updated_by_id BIGINT UNSIGNED DEFAULT NULL,
      updated_by_name VARCHAR(191) DEFAULT NULL,
      PRIMARY KEY (phone)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
  `);

  // ── Migração: identidade da empresa (tenant) e do agente ────────────────
  await ensureColumns(pool, tenantsTable, {
    company_name: "VARCHAR(191) DEFAULT NULL",
    company_description: "TEXT DEFAULT NULL",
    site_url: "VARCHAR(255) DEFAULT NULL",
    catalog_url: "VARCHAR(255) DEFAULT NULL",
    links_json: "LONGTEXT DEFAULT NULL",
  });
  // ── Migração: credenciais WhatsApp Cloud API por tenant (multi-numero) ──
  await ensureColumns(pool, tenantsTable, {
    whatsapp_phone_number_id: "VARCHAR(100) DEFAULT NULL",
    whatsapp_access_token: "VARCHAR(512) DEFAULT NULL",
    whatsapp_app_secret: "VARCHAR(255) DEFAULT NULL",
    whatsapp_business_account_id: "VARCHAR(100) DEFAULT NULL",
  });
  // ── Migração: estágios de reengajamento por inatividade (JSON, nível tenant) ──
  await ensureColumns(pool, tenantsTable, {
    reengagement_stages_json: "LONGTEXT DEFAULT NULL",
  });
  // ── Migração: job de fila sabe de qual loja é, sem depender só do telefone ──
  await ensureColumns(pool, queueTable, {
    client_id: "VARCHAR(100) DEFAULT NULL",
  });
  await ensureColumns(pool, agentsTable, {
    persona_name: "VARCHAR(100) DEFAULT NULL",
    persona_role: "VARCHAR(150) DEFAULT NULL",
  });

  return true;
}

// ── Migração: adiciona colunas que ainda não existem na tabela ──────────
async function ensureColumns(pool, table, columns) {
  const [existing] = await pool.query(`SHOW COLUMNS FROM \`${table}\``);
  const existingNames = new Set(existing.map((c) => c.Field));
  for (const [column, definition] of Object.entries(columns)) {
    if (!existingNames.has(column)) {
      await pool.query(`ALTER TABLE \`${table}\` ADD COLUMN \`${column}\` ${definition}`);
    }
  }
}

async function persistRuntimeLog(type, message, details = null) {
  const pool = await getDbPool();
  if (!pool) {
    return;
  }

  const logsTable = getTableName("runtime_logs");
  await pool.execute(
    `INSERT INTO \`${logsTable}\` (type, message, details_json, created_at) VALUES (?, ?, ?, ?)`,
    [type, message, details ? JSON.stringify(details) : null, nowMysql()]
  );
}

async function persistTrackedMessage(entry) {
  const pool = await getDbPool();
  if (!pool || !entry?.id) {
    return;
  }

  const trackerTable = getTableName("message_tracker");
  const latestStatus = entry.latestStatus || null;
  const deliveredAt = latestStatus === "delivered" ? nowMysql() : null;
  const readAt = latestStatus === "read" ? nowMysql() : null;
  const failedAt = latestStatus === "failed" ? nowMysql() : null;

  await pool.execute(
    `INSERT INTO \`${trackerTable}\`
      (id, queue_job_id, recipient_id, latest_status, type, template_name, api_accepted, accepted_at, delivered_at, read_at, failed_at, last_webhook_at, conversation_id, pricing_category, pricing_billable, wa_id, input_phone, metadata_json, errors_json)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE
      queue_job_id = COALESCE(VALUES(queue_job_id), queue_job_id),
      recipient_id = COALESCE(VALUES(recipient_id), recipient_id),
      latest_status = COALESCE(VALUES(latest_status), latest_status),
      type = COALESCE(VALUES(type), type),
      template_name = COALESCE(VALUES(template_name), template_name),
      api_accepted = VALUES(api_accepted),
      accepted_at = COALESCE(VALUES(accepted_at), accepted_at),
      delivered_at = COALESCE(VALUES(delivered_at), delivered_at),
      read_at = COALESCE(VALUES(read_at), read_at),
      failed_at = COALESCE(VALUES(failed_at), failed_at),
      last_webhook_at = COALESCE(VALUES(last_webhook_at), last_webhook_at),
      conversation_id = COALESCE(VALUES(conversation_id), conversation_id),
      pricing_category = COALESCE(VALUES(pricing_category), pricing_category),
      pricing_billable = COALESCE(VALUES(pricing_billable), pricing_billable),
      wa_id = COALESCE(VALUES(wa_id), wa_id),
      input_phone = COALESCE(VALUES(input_phone), input_phone),
      metadata_json = COALESCE(VALUES(metadata_json), metadata_json),
      errors_json = COALESCE(VALUES(errors_json), errors_json)`,
    [
      entry.id,
      entry.queueJobId || null,
      entry.recipientId || null,
      latestStatus,
      entry.type || null,
      entry.templateName || null,
      entry.apiAccepted ? 1 : 0,
      toMysqlDateTime(entry.acceptedAt),
      deliveredAt,
      readAt,
      failedAt,
      toMysqlDateTime(entry.lastWebhookAt),
      entry.conversationId || null,
      entry.pricingCategory || null,
      typeof entry.pricingBillable === "boolean" ? (entry.pricingBillable ? 1 : 0) : null,
      entry.waId || null,
      entry.input || null,
      entry.metadata ? JSON.stringify(entry.metadata) : null,
      entry.errors ? JSON.stringify(entry.errors) : null,
    ]
  );
}

async function queueTemplateJob(job) {
  const pool = await getDbPool();
  if (!pool) {
    throw new Error("Fila MySQL indisponivel. Configure mysql2 e as variaveis de banco.");
  }

  const queueTable = getTableName("queue_jobs");
  const [result] = await pool.execute(
    `INSERT INTO \`${queueTable}\`
      (automation_id, lead_id, event_name, flow_name, flow_classification, template_name, template_language, template_ref_json, lead_payload_json, context_payload_json, automation_meta_json, scheduled_for, status, attempts, client_id)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?)`,
    [
      Number(job.automationId || 0),
      Number(job.leadId || 0),
      String(job.eventName || ""),
      job.automationMeta?.flow || null,
      Number(job.flowClassification || job.automationMeta?.classification || 2),
      job.templateRef?.name || null,
      job.templateRef?.language || job.templateLanguage || "pt_BR",
      JSON.stringify(job.templateRef || {}),
      JSON.stringify(job.leadPayload || {}),
      JSON.stringify(job.contextPayload || {}),
      JSON.stringify(job.automationMeta || {}),
      job.scheduledFor || nowMysql(),
      job.tenantId || job.clientId || null,
    ]
  );

  return {
    id: result.insertId,
    scheduledFor: job.scheduledFor || nowMysql(),
    status: "pending",
  };
}

async function markQueueJobProcessing(jobId, attempts) {
  const pool = await getDbPool();
  if (!pool) return;
  const queueTable = getTableName("queue_jobs");
  await pool.execute(
    `UPDATE \`${queueTable}\` SET status = 'processing', attempts = ?, last_error = NULL WHERE id = ?`,
    [attempts, jobId]
  );
}

async function markQueueJobResult(jobId, patch) {
  const pool = await getDbPool();
  if (!pool) return;
  const queueTable = getTableName("queue_jobs");
  await pool.execute(
    `UPDATE \`${queueTable}\`
        SET status = ?, remote_message_id = ?, accepted_status = ?, processed_at = ?, last_error = ?
      WHERE id = ?`,
    [
      patch.status || "sent",
      patch.remoteMessageId || null,
      patch.acceptedStatus || null,
      patch.processedAt || nowMysql(),
      patch.lastError || null,
      jobId,
    ]
  );
}

async function fetchDueQueueJobs(limit = 20) {
  const pool = await getDbPool();
  if (!pool) {
    return [];
  }

  const queueTable = getTableName("queue_jobs");
  const [rows] = await pool.execute(
    `SELECT * FROM \`${queueTable}\`
      WHERE status IN ('pending', 'retry') AND scheduled_for <= NOW()
      ORDER BY scheduled_for ASC, id ASC
      LIMIT ?`,
    [Number(limit)]
  );
  return rows;
}

async function fetchQueueStats() {
  const pool = await getDbPool();
  if (!pool) {
    return {
      pending: 0,
      processing: 0,
      sent: 0,
      failed: 0,
      retry: 0,
      delivered: 0,
      read: 0,
      queued: 0,
    };
  }

  const queueTable = getTableName("queue_jobs");
  const trackerTable = getTableName("message_tracker");
  const [queueRows] = await pool.query(`SELECT status, COUNT(*) total FROM \`${queueTable}\` GROUP BY status`);
  const [trackerRows] = await pool.query(`SELECT latest_status, COUNT(*) total FROM \`${trackerTable}\` WHERE queue_job_id IS NOT NULL GROUP BY latest_status`);

  const stats = {
    pending: 0,
    processing: 0,
    sent: 0,
    failed: 0,
    retry: 0,
    delivered: 0,
    read: 0,
    queued: 0,
  };

  for (const row of queueRows) {
    const status = String(row.status || "");
    if (Object.prototype.hasOwnProperty.call(stats, status)) {
      stats[status] = Number(row.total || 0);
    }
    stats.queued += Number(row.total || 0);
  }

  for (const row of trackerRows) {
    const status = String(row.latest_status || "");
    if (status === "delivered") stats.delivered = Number(row.total || 0);
    if (status === "read") stats.read = Number(row.total || 0);
  }

  return stats;
}

async function fetchTrackedMessages(limit = 50) {
  const normalizedLimit = Math.max(1, Number(limit || 50));
  const pool = await getDbPool();
  if (!pool) {
    return messageTracker.slice(0, normalizedLimit);
  }

  const trackerTable = getTableName("message_tracker");
  const queueTable = getTableName("queue_jobs");
  const [rows] = await pool.execute(
    `SELECT
        tracker.id,
        tracker.queue_job_id,
        tracker.recipient_id,
        tracker.latest_status,
        tracker.type,
        tracker.template_name,
        tracker.api_accepted,
        tracker.accepted_at,
        tracker.delivered_at,
        tracker.read_at,
        tracker.failed_at,
        tracker.last_webhook_at,
        tracker.conversation_id,
        tracker.pricing_category,
        tracker.pricing_billable,
        tracker.wa_id,
        tracker.input_phone,
        tracker.metadata_json,
        tracker.errors_json,
        tracker.created_at,
        tracker.updated_at,
        queue.automation_id,
        queue.lead_id,
        queue.event_name,
        queue.flow_name,
        queue.flow_classification,
        queue.scheduled_for,
        queue.status AS queue_status,
        queue.attempts,
        queue.remote_message_id,
        queue.accepted_status,
        queue.processed_at,
        queue.last_error
      FROM \`${trackerTable}\` tracker
      LEFT JOIN \`${queueTable}\` queue ON queue.id = tracker.queue_job_id
      ORDER BY COALESCE(tracker.read_at, tracker.delivered_at, tracker.failed_at, tracker.accepted_at, tracker.updated_at, tracker.created_at) DESC
      LIMIT ?`,
    [normalizedLimit]
  );

  return rows.map((row) => ({
    id: row.id,
    queueJobId: row.queue_job_id,
    recipientId: row.recipient_id,
    latestStatus: row.latest_status,
    type: row.type,
    templateName: row.template_name,
    apiAccepted: Boolean(row.api_accepted),
    acceptedAt: row.accepted_at,
    deliveredAt: row.delivered_at,
    readAt: row.read_at,
    failedAt: row.failed_at,
    lastWebhookAt: row.last_webhook_at,
    conversationId: row.conversation_id,
    pricingCategory: row.pricing_category,
    pricingBillable: row.pricing_billable === null ? null : Boolean(row.pricing_billable),
    waId: row.wa_id,
    input: row.input_phone,
    metadata: safeJsonParse(row.metadata_json),
    errors: safeJsonParse(row.errors_json),
    automationId: row.automation_id,
    leadId: row.lead_id,
    eventName: row.event_name,
    flowName: row.flow_name,
    flowClassification: row.flow_classification,
    scheduledFor: row.scheduled_for,
    queueStatus: row.queue_status,
    attempts: row.attempts,
    remoteMessageId: row.remote_message_id,
    acceptedStatus: row.accepted_status,
    processedAt: row.processed_at,
    lastError: row.last_error,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }));
}

function safeJsonParse(value) {
  if (!value || typeof value !== "string") {
    return null;
  }

  try {
    return JSON.parse(value);
  } catch (_error) {
    return null;
  }
}

async function processQueueJobs(limit = 20) {
  const jobs = await fetchDueQueueJobs(limit);
  let processed = 0;
  let sent = 0;
  let failed = 0;

  for (const job of jobs) {
    processed += 1;
    let jobClientId, jobTenant;
    try {
      const leadState = JSON.parse(job.lead_payload_json || "{}");
      jobClientId = job.client_id || (await getClientIdForPhone(leadState.phone));
      jobTenant = jobClientId ? await getTenantById(jobClientId) : null;
      if (!await verificarEstadoOficial({...job, client_id: jobClientId}, jobTenant, {axios})) {
        await markQueueJobResult(job.id, {status:"cancelled", processedAt:nowMysql(), lastError:"Automação desativada, removida ou alterada"});
        addLog("queue_cancelled", "Job bloqueado pelo estado atual da automação.", {queueJobId:job.id});
        continue;
      }
    } catch (error) {
      addLog("queue_state_unavailable", "Verificação indisponível; job preservado sem envio.", {queueJobId:job.id});
      continue;
    }
    const attempts = Number(job.attempts || 0) + 1;
    await markQueueJobProcessing(job.id, attempts);

    try {
      const templateRef = JSON.parse(job.template_ref_json || "{}");
      const leadPayload = JSON.parse(job.lead_payload_json || "{}");
      const templateName = templateRef.name || job.template_name;
      const languageCode = templateRef.language || job.template_language || "pt_BR";
      const bodyParameters = Array.isArray(templateRef.bodyParameters) && templateRef.bodyParameters.length
        ? templateRef.bodyParameters
        : [leadPayload.name || " "];

      const payload = {
        messaging_product: "whatsapp",
        to: leadPayload.phone,
        type: "template",
        template: {
          name: templateName,
          language: {
            code: languageCode,
          },
          components: [
            {
              type: "body",
              parameters: bodyParameters.map((text) => ({
                type: "text",
                text: String(text),
              })),
            },
          ],
        },
      };


      const data = await waContext.run(waCredentialsForTenant(jobTenant), () => sendWhatsAppRequest(payload));
      const messageId = data.messages?.[0]?.id || null;
      const acceptedStatus = data.messages?.[0]?.message_status || "accepted";

      upsertTrackedMessage({
        id: messageId,
        queueJobId: job.id,
        type: "template",
        to: leadPayload.phone,
        recipientId: leadPayload.phone,
        templateName,
        acceptedAt: new Date().toISOString(),
        latestStatus: acceptedStatus,
        apiAccepted: true,
        input: data.contacts?.[0]?.input || leadPayload.phone,
        waId: data.contacts?.[0]?.wa_id || null,
      });

      await markQueueJobResult(job.id, {
        status: "sent",
        remoteMessageId: messageId,
        acceptedStatus,
        processedAt: nowMysql(),
      });

      addLog("queue_sent", `Job ${job.id} enviado para ${leadPayload.phone}.`, {
        templateName,
        messageId,
        acceptedStatus,
      });
      sent += 1;
    } catch (error) {
      await markQueueJobResult(job.id, {
        status: "failed",
        processedAt: nowMysql(),
        lastError: error.response?.data ? JSON.stringify(error.response.data) : error.message,
      });
      addLog("queue_error", `Falha ao processar job ${job.id}.`, error.response?.data || error.message);
      failed += 1;
    }
  }

  return {
    processed,
    sent,
    failed,
    pendingFound: jobs.length,
  };
}

function startQueueWorker() {
  if (queueWorkerHandle || !isMySqlQueueEnabled()) {
    return;
  }

  queueWorkerHandle = setInterval(() => {
    processQueueJobs(20).catch((error) => {
      addLog("queue_worker_error", "Falha no worker automatico da fila.", error.message);
    });
  }, Math.max(5000, queuePollIntervalMs));
}

function startReengagementWorker() {
  if (reengagementWorkerHandle || !isMySqlQueueEnabled() || !reengagementEnabled) {
    return;
  }

  reengagementWorkerHandle = setInterval(() => {
    runReengagementSweep().catch((error) => {
      addLog("reengagement_worker_error", "Falha no worker automatico de reengajamento.", error.message);
    });
  }, Math.max(60000, reengagementPollIntervalMs));
}

function validateConfig() {
  const missing = [];
  const creds = currentWaCredentials();

  if (!creds.phoneNumberId) missing.push("WHATSAPP_PHONE_NUMBER_ID");
  if (!creds.accessToken) missing.push("WHATSAPP_ACCESS_TOKEN");

  if (missing.length) {
    throw new Error(`Variaveis ausentes no .env: ${missing.join(", ")}`);
  }
}

function verifyMetaSignature(req, secretOverride) {
  const secret = secretOverride || appSecret;
  if (!secret) return true;

  const signature = req.header("x-hub-signature-256");
  if (!signature || !req.rawBody) return false;

  const expected = `sha256=${crypto
    .createHmac("sha256", secret)
    .update(req.rawBody)
    .digest("hex")}`;

  const signatureBuffer = Buffer.from(signature);
  const expectedBuffer = Buffer.from(expected);

  if (signatureBuffer.length !== expectedBuffer.length) {
    return false;
  }

  return crypto.timingSafeEqual(signatureBuffer, expectedBuffer);
}

function extractWebhookMessages(body) {
  const entries = Array.isArray(body.entry) ? body.entry : [];
  const messages = [];
  const statuses = [];

  for (const entry of entries) {
    const changes = Array.isArray(entry.changes) ? entry.changes : [];
    for (const change of changes) {
      const value = change.value || {};
      const receivingPhoneNumberId = value.metadata?.phone_number_id || null;
      const contacts = Array.isArray(value.contacts) ? value.contacts : [];
      const contactNames = new Map(
        contacts.map((contact) => [String(contact.wa_id || ""), contact.profile?.name || null])
      );
      if (Array.isArray(value.messages)) {
        for (const message of value.messages) {
          messages.push({
            receivingPhoneNumberId,
            from: message.from,
            id: message.id,
            timestamp: message.timestamp,
            type: message.type,
            text: message.text?.body || null,
            buttonReply: message.interactive?.button_reply?.title || null,
            buttonReplyId: message.interactive?.button_reply?.id || message.interactive?.list_reply?.id || null,
            listReply: message.interactive?.list_reply?.title || null,
            profileName: contactNames.get(String(message.from || "")) || null,
            audioId: message.audio?.id || null,
            audioMimeType: message.audio?.mime_type || null,
            audioVoice: Boolean(message.audio?.voice),
            imageCaption: message.image?.caption || null,
            documentCaption: message.document?.caption || null,
            imageId: message.image?.id || null,
            imageMimeType: message.image?.mime_type || null,
            videoId: message.video?.id || null,
            videoMimeType: message.video?.mime_type || null,
            videoCaption: message.video?.caption || null,
            documentId: message.document?.id || null,
            documentMimeType: message.document?.mime_type || null,
            documentFilename: message.document?.filename || null,
            stickerId: message.sticker?.id || null,
            stickerMimeType: message.sticker?.mime_type || null,
          });
        }
      }

      if (Array.isArray(value.statuses)) {
        for (const status of value.statuses) {
          statuses.push({
            receivingPhoneNumberId,
            id: status.id,
            status: status.status,
            recipientId: status.recipient_id,
            timestamp: status.timestamp,
            conversationId: status.conversation?.id || null,
            pricingCategory: status.pricing?.category || null,
            pricingBillable: status.pricing?.billable ?? null,
            errors: Array.isArray(status.errors)
              ? status.errors.map((error) => ({
                  code: error.code,
                  title: error.title,
                  message: error.message,
                  errorData: error.error_data || null,
                }))
              : [],
          });
        }
      }
    }
  }

  return { messages, statuses };
}

async function sendWhatsAppRequest(payload) {
  const creds = currentWaCredentials();
  const response = await axios.post(`${baseUrl}/${creds.phoneNumberId}/messages`, payload, {
    headers: {
      Authorization: `Bearer ${creds.accessToken}`,
      "Content-Type": "application/json",
    },
  });

  return response.data;
}

async function downloadWhatsAppMedia(mediaId) {
  const creds = currentWaCredentials();
  const metaResponse = await axios.get(`${baseUrl}/${mediaId}`, {
    headers: {
      Authorization: `Bearer ${creds.accessToken}`,
    },
  });

  const downloadUrl = metaResponse.data?.url;
  if (!downloadUrl) {
    throw new Error("Meta nao retornou URL de download para a midia recebida.");
  }

  const mediaResponse = await axios.get(downloadUrl, {
    responseType: "arraybuffer",
    headers: {
      Authorization: `Bearer ${creds.accessToken}`,
    },
  });

  return {
    mimeType: metaResponse.data?.mime_type || mediaResponse.headers["content-type"] || "audio/ogg",
    base64: Buffer.from(mediaResponse.data).toString("base64"),
  };
}

// ── Identifica client_id de um telefone sem resolver o tenant inteiro ────
async function getClientIdForPhone(phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const [rows] = await pool.execute(
    `SELECT client_id FROM \`${getTableName("phone_tenant_map")}\` WHERE phone = ?`, [phone]
  );
  return rows[0]?.client_id || null;
}

// ── Monta o conteúdo a ser salvo em conversations para uma mensagem recebida ──
function buildIncomingMessageBody(message) {
  if (message.imageId) {
    return JSON.stringify({ kind: "media", mediaType: "image", mediaId: message.imageId, mime: message.imageMimeType, caption: message.imageCaption || "" });
  }
  if (message.videoId) {
    return JSON.stringify({ kind: "media", mediaType: "video", mediaId: message.videoId, mime: message.videoMimeType, caption: message.videoCaption || "" });
  }
  if (message.audioId) {
    return JSON.stringify({ kind: "media", mediaType: "audio", mediaId: message.audioId, mime: message.audioMimeType, caption: "" });
  }
  if (message.documentId) {
    return JSON.stringify({ kind: "media", mediaType: "document", mediaId: message.documentId, mime: message.documentMimeType, caption: message.documentCaption || "", filename: message.documentFilename || "" });
  }
  if (message.stickerId) {
    return JSON.stringify({ kind: "media", mediaType: "image", mediaId: message.stickerId, mime: message.stickerMimeType, caption: "" });
  }
  return getIncomingMessageText(message) || "[mensagem]";
}

// ── Marcador de mídia enviada pela IA/atendente (mesmo formato lido pelo shortcode) ──
function buildOutgoingMediaMarker(mediaType, url, caption = "", filename = "") {
  return JSON.stringify({ kind: "media", mediaType, url, caption: caption || "", filename: filename || "" });
}

async function requestWordPressAssistantReply(message) {
  if (!wordpressAssistantUrl || !wordpressAssistantToken) {
    return null;
  }

  const payload = {
    from: message.from,
    name: message.profileName || "",
    type: message.type,
    message: getIncomingMessageText(message),
    button_reply: message.buttonReply || "",
    list_reply: message.listReply || "",
  };

  if (message.type === "audio" && message.audioId) {
    const audio = await downloadWhatsAppMedia(message.audioId);
    payload.audio_base64 = audio.base64;
    payload.audio_mime_type = audio.mimeType;
  }

  const response = await axios.post(wordpressAssistantUrl, payload, {
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${wordpressAssistantToken}`,
    },
    timeout: 60000,
  });

  return response.data;
}

async function sendTextMessagesInSequence(to, chunks) {
  for (const chunk of chunks) {
    const body = String(chunk || "").trim();
    if (!body) continue;
    await sendWhatsAppRequest({
      messaging_product: "whatsapp",
      to,
      type: "text",
      text: {
        body,
        preview_url: false,
      },
    });
  }
}

async function handleIncomingMessageWithAssistant(message) {
  // ── Persiste a mensagem recebida (texto ou mídia) independente do modo ──
  // Prioriza o tenant dono do numero que recebeu (deterministico); só cai no
  // cache por telefone (phone_tenant_map) se esse numero nao tiver tenant
  // proprio — evita logar a conversa na loja errada quando o mesmo telefone
  // ja foi visto antes em outro numero/loja.
  if (isMySqlQueueEnabled()) {
    try {
      const cid = (message.receivingPhoneNumberId
        && (await getTenantByWhatsAppNumber(message.receivingPhoneNumberId))?.client_id)
        || (await getClientIdForPhone(message.from))
        || "manual";
      await saveConversationMessage(cid, message.from, "user", buildIncomingMessageBody(message), null);
      void backfillLeadName(cid, message.from, message.profileName || null);
    } catch (e) {
      addLog("conversation_save_error", "Falha ao salvar mensagem recebida.", { from: message.from, error: e.message });
    }
  }
  // ── Verifica se conversa está em atendimento humano ──────────────────
  if (isMySqlQueueEnabled()) {
    const inHuman = await isPhoneInHumanAttendance(message.from).catch(() => false);
    if (inHuman) {
      addLog("assistant_skip", "Conversa em atendimento humano — IA silenciada.", { from: message.from });
      return;
    }
  }
  // ── MODO 1: IA nativa na VPS (Gemini) ────────────────────────────────
  if (geminiApiKey && isMySqlQueueEnabled()) {
    try {
      const tenant = (message.receivingPhoneNumberId && await getTenantByWhatsAppNumber(message.receivingPhoneNumberId))
        || await resolveTenantForPhone(message.from);
      if (!tenant) {
        addLog("assistant_skip", "Nenhum tenant encontrado para o numero. Tentando fallback WP.", { from: message.from });
        return _handleWithWordPress(message);
      }
      const allAgents = await getAgents();
      const userText = getIncomingMessageText(message);
      const agent = resolveAgentForTenant(tenant.client_id, allAgents, userText);
      if (!agent) {
        addLog("assistant_skip", "Nenhum agente configurado para o tenant.", { clientId: tenant.client_id });
        return _handleWithWordPress(message);
      }
      let leadContext = await fetchLeadContextFromWP(tenant, message.from).catch(() => null);
      if (!leadContext?.found) {
        leadContext = await fetchLeadContextFromCache(tenant.client_id, message.from).catch(() => null);
        if (leadContext?.found) addLog("assistant_info", "Lead context lido do cache local da VPS.", { from: message.from });
      }
      const history = await getConversationHistory(tenant.client_id, message.from, 10);
      const knowledgeItems = getRelevantKnowledge(await getKnowledgeItems(agent.id), userText);
      // Declara audioBase64 antes de qualquer uso
      let audioBase64 = null;
      let audioMimeType = null;
      if (message.type === "audio" && message.audioId) {
        const audio = await downloadWhatsAppMedia(message.audioId).catch(() => null);
        if (audio) { audioBase64 = audio.base64; audioMimeType = audio.mimeType; }
      }

      // ── Camada de intenção + ferramentas ──────────────────────────
      const convState  = await getConvState(message.from, tenant.client_id);
      // ── Seleção de produto via botão/lista interativa ─────────────
      const isProductSelection = message.buttonReplyId?.startsWith("product_") || message.listReplyId?.startsWith?.("product_");
      if (isProductSelection) {
        const selectedId = parseInt((message.buttonReplyId || "").replace("product_", ""));
        if (selectedId > 0) {
          const productDetail = await wpToolCall(tenant, `/product-detail?id=${selectedId}`).catch(() => null);
          if (productDetail?.found && productDetail?.product) {
            const p = productDetail.product;
            // Salva produto selecionado no estado
            await setConvState(message.from, tenant.client_id, {
              awaiting: "product_qty",
              context: { selected_product: p },
            }).catch(() => {});
            await saveConversationMessage(tenant.client_id, message.from, "user", `[selecionou: ${p.name}]`, agent.id);
            // Envia foto do produto
            const isSupported = p.image && /\.(jpe?g|jpg|png|webp)(\?.*)?$/i.test(p.image);
            if (isSupported) {
              const caption = `*${p.name}*\n💰 ${p.price_formatted}${p.on_sale && p.discount_percent ? ` (${p.discount_percent} off)` : ""}\n✅ ${p.stock_quantity || "em estoque"} unidades`;
              const sentImg = await sendWhatsAppRequest({ messaging_product: "whatsapp", to: message.from, type: "image", image: { link: p.image, caption: caption.slice(0, 1024) } }).catch(() => null);
              if (sentImg) {
                await saveConversationMessage(tenant.client_id, message.from, "assistant", buildOutgoingMediaMarker("image", p.image, caption.slice(0, 1024)), agent.id).catch(() => {});
              }
            }
            // Botões de quantidade
            await new Promise((r) => setTimeout(r, 600));
            await sendWhatsAppRequest({
              messaging_product: "whatsapp",
              to: message.from,
              type: "interactive",
              interactive: {
                type: "button",
                body: { text: `Quantas unidades de *${truncate(p.name, 60)}* você quer?` },
                action: {
                  buttons: [
                    { type: "reply", reply: { id: `qty_1_${p.id}`, title: "1 unidade" } },
                    { type: "reply", reply: { id: `qty_2_${p.id}`, title: "2 unidades" } },
                    { type: "reply", reply: { id: `qty_3_${p.id}`, title: "3 unidades" } },
                  ],
                },
              },
            }).catch(() => {
              sendTextMessagesInSequence(message.from, [`Quantas unidades você quer?\nDigite um número (ex: 2)`]).catch(() => {});
            });
            const msg = `Ótima escolha! *${p.name}* por *${p.price_formatted}*. Quantas unidades?`;
            await saveConversationMessage(tenant.client_id, message.from, "assistant", msg, agent.id);
            return;
          }
        }
        // Botão de quantidade (qty_N_PRODUCTID)
        const isQtyBtn = message.buttonReplyId?.startsWith("qty_");
        if (isQtyBtn) {
          const parts = (message.buttonReplyId || "").split("_");
          const qty = parseInt(parts[1]) || 1;
          const productId = parseInt(parts[2]) || 0;
          const product = productId > 0
            ? (await wpToolCall(tenant, `/product-detail?id=${productId}`).catch(() => null))?.product
            : convState.context?.selected_product;
          if (product) {
            const phone = leadContext?.phone || message.from;
            const name  = leadContext?.name || "";
            await saveConversationMessage(tenant.client_id, message.from, "user", `[quantidade: ${qty}x ${product.name}]`, agent.id);
            if (convState.verified_email) {
              const result = await resolveShippingAndCreateOrder(tenant, message.from, phone, convState.verified_email, name, product, qty, convState);

              if (result.order_created) {
                const oc = result.order_created;
                const shippingLine = result.shipping_quote
                  ? `\n🚚 Frete: ${result.shipping_quote.label} — ${result.shipping_quote.cost_formatted}`
                  : (result.shipping_unavailable ? `\n🚚 Frete: será confirmado à parte (não consegui calcular automaticamente)` : "");
                const reply = `✅ Pedido criado!\n\n📦 ${product.name} x${qty}${shippingLine}\n💰 Total: ${oc.total}\n\n💳 Pague aqui:\n${oc.payment_url}`;
                await sendTextMessagesInSequence(message.from, [reply]);
                await saveConversationMessage(tenant.client_id, message.from, "assistant", reply, agent.id);
                return;
              }

              if (result.needs_address) {
                const askCep = `📋 *RESUMO DO SEU PEDIDO*\n• ${product.name} x${qty}\n\n📍 Pra calcular o frete certinho, me manda seu *CEP*? Se não souber, pode me passar o endereço completo (rua, número, complemento, bairro, cidade e UF).`;
                await sendTextMessagesInSequence(message.from, [askCep]);
                await saveConversationMessage(tenant.client_id, message.from, "assistant", askCep, agent.id);
                return;
              }
              // result.order_failed → cai pro bloco de baixo (comportamento já existente, inalterado)
            }
            // Pede email
            await setConvState(message.from, tenant.client_id, {
              awaiting: "email_for_order",
              context: { pending_order: { product_id: product.id, product_name: product.name, price: product.price_formatted, quantity: qty } },
            }).catch(() => {});
            const total = (parseFloat(String(product.price || "0").replace(",", ".")) * qty).toFixed(2).replace(".", ",");
            const askEmail = `📋 *RESUMO DO PEDIDO*\n• ${product.name} x${qty}\n• Total: *R$ ${total}*\n\n✉️ *INFORME SEU E-MAIL CADASTRADO* para confirmar e gerar o link de pagamento:`;
            await sendTextMessagesInSequence(message.from, [askEmail]);
            await saveConversationMessage(tenant.client_id, message.from, "assistant", askEmail, agent.id);
            return;
          }
        }
      }

      const intent = detectIntent(userText);
      // Mensagem de espera quando vai buscar produto (evita silêncio)
      if ((intent === "product_inquiry" || intent === "purchase_intent") && !audioBase64) {
        sendTextMessagesInSequence(message.from, ["🔍 Deixa eu verificar aqui para você..."]).catch(() => {});
        await new Promise((r) => setTimeout(r, 400));
      }
      const tools = await executeTools(intent, userText, tenant, leadContext, convState, message.from);
      addLog("assistant_tools", "Intenção detectada e ferramentas executadas.", {
        from: message.from, intent,
        productsFound: tools.products?.length || 0,
        ordersFound: tools.orders?.length || 0,
        needsEmail: tools.needs_email || false,
      });
      // Salva estado se precisar de e-mail (aguardando verificação)
      if (tools.needs_email && convState.awaiting !== "email_for_orders") {
        await setConvState(message.from, tenant.client_id, { awaiting: "email_for_orders" });
      }
      // Se o cliente está aguardando verificação e a mensagem parece um e-mail
      const awaitingEmail = convState.awaiting === "email_for_orders" || convState.awaiting === "email_for_order";
      if (awaitingEmail && /\S+@\S+\.\S+/.test(userText)) {
        const emailMatch = userText.match(/[\w.-]+@[\w.-]+\.[a-z]{2,}/i);
        if (emailMatch) {
          const verif = await verifyCustomer(tenant, message.from, emailMatch[0]).catch(() => null);
          if (verif?.verified) {
            const patch = {
              verified_email: emailMatch[0],
              verified_customer_id: verif.customer_id || null,
              verified_at: new Date().toISOString().slice(0, 19).replace("T", " "),
              awaiting: null,
            };
            // Se o cadastro já tem endereço completo, aproveita e pula a pergunta de CEP
            if (verif.address && verif.address.postcode) {
              patch.context = { ...(convState.context || {}), shipping_address: { ...verif.address, source: "customer_registry" } };
            }
            await setConvState(message.from, tenant.client_id, patch);

            // convState "efetivo" pra esta execução (o patch acima ainda não foi relido do banco)
            const effectiveConvState = { ...convState, context: patch.context || convState.context || {} };

            if (convState.awaiting === "email_for_order" && convState.context?.pending_order) {
              // Cria o pedido pendente agora que o e-mail foi verificado (já resolvendo frete se possível)
              const po = convState.context.pending_order;
              const product = { id: po.product_id, name: po.product_name, price_formatted: po.price };
              const result = await resolveShippingAndCreateOrder(
                tenant, message.from, message.from, emailMatch[0], leadContext?.name || "", product, po.quantity, effectiveConvState
              );
              Object.assign(tools, result); // order_created | needs_address | order_failed (+ shipping_quote / shipping_unavailable)
            } else {
              // Era rastreio — busca pedidos
              const orderData = await getOrderTracking(tenant, message.from, emailMatch[0]).catch(() => null);
              if (orderData?.found) tools.orders = orderData.orders;
              else tools.no_orders = true;
            }
            tools.needs_email = false;
            tools.needs_email_for_order = false;
          } else {
            tools.needs_email = false;
            tools.needs_email_for_order = false;
            tools.email_not_found = true;
          }
        }
      }
      // ── Coleta de CEP/endereço para calcular frete ─────────────────────────
      if (convState.awaiting === "cep_or_address") {
        const cepMatch = userText.match(/(\d{5})-?(\d{3})/);
        if (cepMatch) {
          const cep = cepMatch[1] + cepMatch[2];
          const viaCep = await lookupCep(cep).catch(() => null);
          if (viaCep && viaCep.address_1) {
            await setConvState(message.from, tenant.client_id, {
              awaiting: "address_number_complement",
              context: { ...(convState.context || {}), cep_lookup_pending: viaCep },
            });
            tools.needs_address_number = true;
            tools.resolved_cep_address = viaCep;
          } else {
            tools.cep_not_found = true;
          }
        } else {
          const manual = parseManualAddress(userText);
          if (manual && manual.address_1) {
            await setConvState(message.from, tenant.client_id, {
              awaiting: null,
              context: { ...(convState.context || {}), shipping_address: manual },
            });
            if (convState.context?.pending_order) {
              const po = convState.context.pending_order;
              const product = { id: po.product_id, name: po.product_name, price_formatted: po.price };
              const result = await resolveShippingAndCreateOrder(
                tenant, message.from, message.from, convState.verified_email, leadContext?.name || "", product, po.quantity,
                { ...convState, context: { ...(convState.context || {}), shipping_address: manual } }
              );
              Object.assign(tools, result);
            }
          } else {
            tools.address_parse_failed = true;
          }
        }
      } else if (convState.awaiting === "address_number_complement" && convState.context?.cep_lookup_pending) {
        const numMatch = userText.match(/\d+/);
        const number = numMatch ? numMatch[0] : "S/N";
        const complement = userText.replace(numMatch ? numMatch[0] : "", "").trim();
        const base = convState.context.cep_lookup_pending;
        const fullAddress = {
          ...base,
          address_1: `${base.address_1}, ${number}`,
          number,
          complement: complement || null,
          source: "viacep",
        };
        await setConvState(message.from, tenant.client_id, {
          awaiting: null,
          context: { ...(convState.context || {}), shipping_address: fullAddress, cep_lookup_pending: null },
        });
        if (convState.context?.pending_order) {
          const po = convState.context.pending_order;
          const product = { id: po.product_id, name: po.product_name, price_formatted: po.price };
          const result = await resolveShippingAndCreateOrder(
            tenant, message.from, message.from, convState.verified_email, leadContext?.name || "", product, po.quantity,
            { ...convState, context: { ...(convState.context || {}), shipping_address: fullAddress } }
          );
          Object.assign(tools, result);
        }
      }
      // Ticks azuis + "digitando..." em uma única requisição (formato obrigatório da API)
      const typingStart = Date.now();
      await sendWhatsAppRequest({
        messaging_product: "whatsapp",
        status: "read",
        message_id: message.id,
        typing_indicator: { type: "text" },
      }).catch((e) => addLog("typing_error", "Falha ao enviar typing indicator.", e?.response?.data || e?.message));

      const systemPrompt = buildPersonalizedPrompt(agent, leadContext, knowledgeItems, tools, tenant);
      const reply = await callGeminiDirect(geminiApiKey, systemPrompt, history, userText, audioBase64, audioMimeType);
      if (!reply) {
        addLog("assistant_skip", "Gemini nao retornou resposta.", { from: message.from });
        return;
      }
      const cleanReply = formatForWhatsApp(reply);
      await saveConversationMessage(tenant.client_id, message.from, "assistant", cleanReply, agent.id);
      const transferKeywords = safeJsonParse(agent.transfer_keywords_json) || [];
      const shouldTransfer = transferKeywords.some((kw) => (userText || "").toLowerCase().includes(kw.toLowerCase()));
      // Garante mínimo de tempo visível do "digitando..." descontando o tempo já gasto com Gemini
      const elapsed = Date.now() - typingStart;
      const targetDelay = humanTypingDelay(cleanReply);
      const remaining = Math.max(0, targetDelay - elapsed);
      await new Promise(r => setTimeout(r, remaining));
      await sendTextMessagesInSequence(message.from, chunkMessage(cleanReply, 1000));

      // ── Mídia e interatividade pós-resposta ───────────────────────
      if (tools.products?.length >= 1) {
        const prods = tools.products;
        const isSupportedImg = (url) => url && /\.(jpe?g|jpg|png|webp)(\?.*)?$/i.test(url);

        if (prods.length === 1) {
          // ── 1 produto: foto + texto já enviado ──────────────────────
          const p = prods[0];
          if (isSupportedImg(p.image)) {
            const caption = `${p.name}\n💰 ${p.price_formatted}${p.on_sale && p.discount_percent ? ` (${p.discount_percent} off)` : ""}`;
            const sentImg = await sendWhatsAppRequest({
              messaging_product: "whatsapp", to: message.from, type: "image",
              image: { link: p.image, caption: caption.slice(0, 1024) },
            }).catch((e) => { addLog("image_error", "Falha ao enviar foto.", { url: p.image, error: e.response?.data || e.message }); return null; });
            if (sentImg) {
              await saveConversationMessage(tenant.client_id, message.from, "assistant", buildOutgoingMediaMarker("image", p.image, caption.slice(0, 1024)), agent.id).catch(() => {});
            }
          }

        } else if (prods.length <= 3) {
          // ── 2-3 produtos: botão interativo COM foto no header (1 imagem + botões) ──
          const firstImg = prods.find(p => isSupportedImg(p.image));
          const buttons  = prods.slice(0, 3).map(p => ({
            type: "reply",
            reply: { id: `product_${p.id}`, title: truncate(p.name, 20) },
          }));
          const bodyText = prods.map(p =>
            `• ${p.name}\n  💰 ${p.price_formatted}${p.on_sale ? ` (${p.discount_percent} off)` : ""}`
          ).join("\n\n");

          if (firstImg?.image) {
            // Botão interativo com header de imagem
            const sentInteractive = await sendWhatsAppRequest({
              messaging_product: "whatsapp", to: message.from, type: "interactive",
              interactive: {
                type: "button",
                header: { type: "image", image: { link: firstImg.image } },
                body: { text: truncate(bodyText, 1024) },
                action: { buttons },
              },
            }).catch(async () => {
              // Fallback: envia fotos individuais + botões separados
              for (const p of prods) {
                if (isSupportedImg(p.image)) {
                  const sentFallbackImg = await sendWhatsAppRequest({ messaging_product: "whatsapp", to: message.from, type: "image",
                    image: { link: p.image, caption: `${p.name} — ${p.price_formatted}` } }).catch(() => null);
                  if (sentFallbackImg) {
                    await saveConversationMessage(tenant.client_id, message.from, "assistant", buildOutgoingMediaMarker("image", p.image, `${p.name} — ${p.price_formatted}`), agent.id).catch(() => {});
                  }
                  await new Promise(r => setTimeout(r, 400));
                }
              }
              sendProductSelectionMessage(message.from, prods, "Qual você prefere? 👆").catch(() => {});
              return null;
            });
            if (sentInteractive) {
              await saveConversationMessage(tenant.client_id, message.from, "assistant", buildOutgoingMediaMarker("image", firstImg.image, truncate(bodyText, 1024)), agent.id).catch(() => {});
            }
          } else {
            sendProductSelectionMessage(message.from, prods, "Qual você prefere? 👆").catch(() => {});
          }

        } else {
          // ── 4+ produtos: galeria de fotos (até 5) + lista de seleção ──
          const withImg = prods.filter(p => isSupportedImg(p.image)).slice(0, 5);
          for (const p of withImg) {
            const caption = `${truncate(p.name, 60)}\n💰 ${p.price_formatted}${p.on_sale ? ` (${p.discount_percent} off)` : ""}`;
            const sentGalleryImg = await sendWhatsAppRequest({
              messaging_product: "whatsapp", to: message.from, type: "image",
              image: { link: p.image, caption },
            }).catch(() => null);
            if (sentGalleryImg) {
              await saveConversationMessage(tenant.client_id, message.from, "assistant", buildOutgoingMediaMarker("image", p.image, caption), agent.id).catch(() => {});
            }
            await new Promise(r => setTimeout(r, 350));
          }
          await new Promise(r => setTimeout(r, 400));
          sendProductSelectionMessage(message.from, prods, `Encontrei ${prods.length} opções. Qual você prefere? 👆`).catch(() => {});
        }
      }
      if (shouldTransfer && agent.transfer_number && String(agent.transfer_number) !== String(message.from)) {
        await sendTextMessagesInSequence(agent.transfer_number, [
          `🔔 Cliente ${message.from}${leadContext?.name ? ` (${leadContext.name})` : ""} solicitou atendimento humano.\nMensagem: "${userText}"`,
        ]);
      }
      addLog("assistant_reply", "Assistente VPS (Gemini) respondeu.", {
        from: message.from, clientId: tenant.client_id, agent: agent.name,
      });
      return;
    } catch (error) {
      addLog("assistant_error", "Falha no assistente VPS. Tentando fallback WP.", error.response?.data || error.message);
    }
  }
  // ── MODO 2: Fallback WordPress ────────────────────────────────────────
  return _handleWithWordPress(message);
}

async function _handleWithWordPress(message) {
  if (!wordpressAssistantUrl || !wordpressAssistantToken) return;
  try {
    const assistant = await requestWordPressAssistantReply(message);
    if (!assistant?.chunks?.length && !assistant?.handoff?.alert_message) {
      addLog("assistant_skip", "Assistente WP nao retornou mensagens.", { from: message.from, mode: assistant?.mode || null });
      return;
    }
    if (Array.isArray(assistant.chunks) && assistant.chunks.length > 0) {
      await sendTextMessagesInSequence(message.from, assistant.chunks);
    }
    if (
      assistant.handoff?.notify_human && assistant.handoff?.number &&
      assistant.handoff?.alert_message && String(assistant.handoff.number) !== String(message.from)
    ) {
      await sendTextMessagesInSequence(assistant.handoff.number, [assistant.handoff.alert_message]);
    }
    addLog("assistant_reply", "Assistente WP respondeu.", {
      from: message.from, chunks: assistant.chunks?.length || 0, handoffNumber: assistant.handoff?.number || null,
    });
  } catch (error) {
    addLog("assistant_error", "Falha no assistente WP.", error.response?.data || error.message);
  }
}

async function handleIncomingMessages(messages) {
  for (const message of messages) {
    await handleIncomingMessageWithAssistant(message);
  }
}

async function fetchPhoneNumberMetadata() {
  const creds = currentWaCredentials();
  const response = await axios.get(`${baseUrl}/${creds.phoneNumberId}`, {
    headers: {
      Authorization: `Bearer ${creds.accessToken}`,
    },
    params: {
      fields: "id,display_phone_number,verified_name",
    },
  });

  return response.data;
}

async function resolveBusinessAccountId(requestWabaId) {
  if (requestWabaId) return requestWabaId;
  const creds = currentWaCredentials();
  if (creds.businessAccountId) return creds.businessAccountId;
  return null;
}

function buildTemplateComponents({
  bodyText,
  footerText,
  bodyExamples,
  headerFormat,
  headerText,
  headerExampleHandle,
}) {
  const components = [];

  const normalizedHeaderFormat = String(headerFormat || "NONE").trim().toUpperCase();
  if (normalizedHeaderFormat === "TEXT" && headerText) {
    components.push({
      type: "HEADER",
      format: "TEXT",
      text: String(headerText).trim(),
    });
  } else if (["IMAGE", "VIDEO", "DOCUMENT"].includes(normalizedHeaderFormat)) {
    const headerComponent = {
      type: "HEADER",
      format: normalizedHeaderFormat,
    };

    if (headerExampleHandle) {
      headerComponent.example = {
        header_handle: [String(headerExampleHandle).trim()],
      };
    }

    components.push(headerComponent);
  }

  if (bodyText) {
    const bodyComponent = {
      type: "BODY",
      text: bodyText,
    };

    if (Array.isArray(bodyExamples) && bodyExamples.length > 0) {
      bodyComponent.example = {
        body_text: [bodyExamples],
      };
    }

    components.push(bodyComponent);
  }

  if (footerText) {
    components.push({
      type: "FOOTER",
      text: footerText,
    });
  }

  return components;
}

async function createMessageTemplate({
  wabaId,
  name,
  category,
  language,
  bodyText,
  footerText,
  bodyExamples,
  headerFormat,
  headerText,
  headerExampleHandle,
  allowCategoryChange,
  components,
}) {
  const response = await axios.post(
    `${baseUrl}/${wabaId}/message_templates`,
    {
      name,
      category,
      language,
      allow_category_change: Boolean(allowCategoryChange),
      components: Array.isArray(components)
        ? components
        : buildTemplateComponents({
            bodyText,
            footerText,
            bodyExamples,
            headerFormat,
            headerText,
            headerExampleHandle,
          }),
    },
    {
      headers: {
        Authorization: `Bearer ${currentWaCredentials().accessToken}`,
        "Content-Type": "application/json",
      },
    }
  );

  return response.data;
}

async function listMessageTemplates(wabaId) {
  const response = await axios.get(`${baseUrl}/${wabaId}/message_templates`, {
    headers: {
      Authorization: `Bearer ${currentWaCredentials().accessToken}`,
    },
    params: {
      limit: 100,
    },
  });

  return response.data;
}


// ─────────────────────────────────────────────────────────────────────
// UPLOAD DE MÍDIA PRO HEADER DE TEMPLATE (imagem/vídeo) — fluxo de
// "Resumable Upload" da Meta: cria uma sessão, envia os bytes, devolve o
// handle que entra em HEADER.example.header_handle na criação do template
// (ver /api/templates/create). Usa App Access Token ({app-id}|{app-secret}),
// não o token do WABA — a Meta exige isso especificamente pra upload de
// mídia de TEMPLATE (mensagem normal usa outro endpoint, /media, que não
// serve pra isso). O App ID nunca foi configurado no .env; é descoberto
// uma vez via /debug_token (informação pública do próprio app, não é
// segredo) e guardado em memória pra não repetir a chamada toda hora.
let cachedAppId = null;
async function resolveAppId(accessToken) {
  if (cachedAppId) return cachedAppId;
  const resp = await axios.get(`${baseUrl}/debug_token`, {
    params: { input_token: accessToken, access_token: accessToken },
  });
  cachedAppId = resp.data?.data?.app_id;
  if (!cachedAppId) throw new Error("Nao foi possivel identificar o App ID da Meta a partir do access token.");
  return cachedAppId;
}

async function uploadTemplateHeaderMedia({ mediaUrl, accessToken, appSecret }) {
  const fileResp = await axios.get(mediaUrl, { responseType: "arraybuffer", headers: { "User-Agent": "PulseInovetimeBot/1.0 (+https://digital.inovetime.com.br)" } });
  const fileBuffer = Buffer.from(fileResp.data);
  const contentType = fileResp.headers["content-type"] || "application/octet-stream";

  const appId = await resolveAppId(accessToken);
  const appToken = `${appId}|${appSecret}`;

  const sessionResp = await axios.post(`${baseUrl}/${appId}/uploads`, null, {
    params: { file_length: fileBuffer.length, file_type: contentType },
    headers: { Authorization: `OAuth ${appToken}` },
  });
  const sessionId = sessionResp.data?.id;
  if (!sessionId) throw new Error("Meta nao retornou o ID da sessao de upload.");

  const uploadResp = await axios.post(`${baseUrl}/${sessionId}`, fileBuffer, {
    headers: {
      Authorization: `OAuth ${appToken}`,
      "Content-Type": contentType,
      file_offset: "0",
    },
    maxBodyLength: Infinity,
    maxContentLength: Infinity,
  });
  const handle = uploadResp.data?.h;
  if (!handle) throw new Error("Meta nao retornou o handle do arquivo enviado.");
  return handle;
}

// =====================================================================
// SEÇÃO: MULTI-TENANT, IA GEMINI E CAMPANHAS
// =====================================================================

// ── Utilitário ────────────────────────────────────────────────────────
function chunkMessage(text, maxLen = 1000) {
  if (!text || text.length <= maxLen) return [String(text)].filter(Boolean);
  const chunks = [];
  let start = 0;
  while (start < text.length) {
    let end = start + maxLen;
    if (end < text.length) {
      const lastNewline = text.lastIndexOf("\n", end);
      const lastPeriod = text.lastIndexOf(". ", end);
      if (lastNewline > start + 100) end = lastNewline + 1;
      else if (lastPeriod > start + 100) end = lastPeriod + 2;
    }
    const part = text.slice(start, Math.min(end, text.length)).trim();
    if (part) chunks.push(part);
    start = end;
  }
  return chunks.filter(Boolean);
}

// ── Simula digitação humana ────────────────────────────────────────────
async function markAsRead(messageId) {
  if (!messageId) return;
  return sendWhatsAppRequest({
    messaging_product: "whatsapp",
    status: "read",
    message_id: messageId,
  }).catch(() => {});
}

function humanTypingDelay(replyText) {
  const len = (replyText || "").length;
  const base = 4000 + Math.random() * 4000; // 4-8s base (visível o suficiente)
  const extra = Math.min(4000, len * 8);     // até +4s para respostas longas
  return Math.round(base + extra);
}

function formatForWhatsApp(text) {
  return text
    .replace(/\*\*(.+?)\*\*/g, "*$1*")   // **negrito** → *negrito*
    .replace(/^#{1,6}\s*(.+)/gm, "*$1*")  // ## Título → *Título* (só no início da linha)
    .replace(/^---+$/gm, "")              // remove linhas ---
    .replace(/^[*-]\s+/gm, "• ")         // - item ou * item → • item
    .replace(/\n{3,}/g, "\n\n")           // 3+ quebras → 2
    .trim();
}

// ── CRUD: Tenants ──────────────────────────────────────────────────────
async function getTenants() {
  const pool = await getDbPool();
  if (!pool) return [];
  const [rows] = await pool.query(`SELECT * FROM \`${getTableName("tenants")}\` ORDER BY created_at ASC`);
  return rows;
}

// ── Reengajamento por inatividade em negociação ────────────────────────
// Normaliza reengagement_stages_json do tenant em um array ordenado por hora,
// descartando estágios sem hora ou sem texto (config incompleta = ignorado).
function parseReengagementStages(tenant) {
  const stages = safeJsonParse(tenant?.reengagement_stages_json);
  if (!Array.isArray(stages)) return [];
  return stages
    .map((s) => ({
      hoursAfter: Number(s.hoursAfter ?? s.hours ?? 0),
      text: String(s.text || "").trim(),
      mediaUrl: s.mediaUrl ? String(s.mediaUrl).trim() : "",
      mediaType: s.mediaType === "video" ? "video" : (s.mediaType === "image" ? "image" : ""),
    }))
    .filter((s) => s.hoursAfter > 0 && s.text)
    .sort((a, b) => a.hoursAfter - b.hoursAfter);
}

// Substitui {{nome}} e {{produto}} pelos dados reais já disponíveis no contexto/lead.
function interpolateReengagementText(text, { leadName, productName }) {
  return String(text || "")
    .replace(/\{\{\s*nome\s*\}\}/gi, leadName || "")
    .replace(/\{\{\s*produto\s*\}\}/gi, productName || "");
}

// Checagem precisa de "negociação ativa" — não confiar apenas no LIKE do SQL,
// pois context_json pode conter "pending_order":null após pedido concluído/cancelado.
function isNegotiationActive(row) {
  if (row.awaiting) return true;
  const context = safeJsonParse(row.context_json) || {};
  return Boolean(context.selected_product) || Boolean(context.pending_order);
}

// Busca candidatos "em negociação" de um tenant, com a última mensagem real do
// cliente e o último estágio já disparado (para saber qual é o PRÓXIMO estágio).
// Pré-filtro SQL é intencionalmente permissivo — a validação fina roda no JS.
async function fetchReengagementCandidates(clientId, limit = 50) {
  const pool = await getDbPool();
  if (!pool) return [];
  const convStateTable = getTableName("conversation_state");
  const conversationsTable = getTableName("conversations");
  const logTable = getTableName("reengagement_log");
  const [rows] = await pool.execute(
    `SELECT cs.phone, cs.client_id, cs.awaiting, cs.context_json,
        (SELECT MAX(c.created_at) FROM \`${conversationsTable}\` c
          WHERE c.client_id = cs.client_id AND c.phone = cs.phone AND c.role = 'user') AS last_user_message_at,
        (SELECT MAX(rl.stage_index) FROM \`${logTable}\` rl
          WHERE rl.client_id = cs.client_id AND rl.phone = cs.phone) AS last_stage_sent
      FROM \`${convStateTable}\` cs
      WHERE cs.client_id = ?
        AND (cs.awaiting IS NOT NULL
             OR cs.context_json LIKE '%"selected_product"%'
             OR cs.context_json LIKE '%"pending_order"%')
      LIMIT ?`,
    [clientId, Number(limit)]
  );
  return rows;
}

// Grava o dedup. INSERT IGNORE + UNIQUE KEY é a garantia real contra duplo envio
// (inclusive se duas passadas do worker se sobrepuserem).
async function logReengagementStageSent(clientId, phone, stageIndex, messageId) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT IGNORE INTO \`${getTableName("reengagement_log")}\` (client_id, phone, stage_index, message_id, sent_at) VALUES (?, ?, ?, ?, ?)`,
    [clientId, phone, stageIndex, messageId || null, nowMysql()]
  );
}

// Limpa o dedup ao concluir um pedido — evita que uma negociação NOVA (semanas
// depois, cliente que já comprou antes) herde o índice de estágio da compra
// anterior e pule estágios ou não dispare nada.
async function clearReengagementLog(clientId, phone) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `DELETE FROM \`${getTableName("reengagement_log")}\` WHERE client_id = ? AND phone = ?`,
    [clientId, phone]
  );
}

async function getLeadNameForPhone(phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const [rows] = await pool.execute(
    `SELECT lead_name FROM \`${getTableName("phone_tenant_map")}\` WHERE phone = ?`,
    [phone]
  );
  return rows[0]?.lead_name || null;
}

// Envia um estágio (texto + mídia opcional) e registra no histórico visível
// no painel de atendimento, reaproveitando buildOutgoingMediaMarker.
async function sendReengagementStage(tenant, row, stageIndex, stage) {
  const clientId = tenant.client_id;
  const phone = row.phone;
  const context = safeJsonParse(row.context_json) || {};
  const productName = context.pending_order?.product_name || context.selected_product?.name || "";
  const leadName = (await getLeadNameForPhone(phone)) || "";
  const text = interpolateReengagementText(stage.text, { leadName, productName });

  let messageId = null;
  if (stage.mediaUrl && stage.mediaType) {
    const mediaObj = { link: stage.mediaUrl, caption: truncate(text, 1024) };
    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
      messaging_product: "whatsapp", to: phone, type: stage.mediaType, [stage.mediaType]: mediaObj,
    }));
    messageId = data.messages?.[0]?.id || null;
    await saveConversationMessage(clientId, phone, "assistant", buildOutgoingMediaMarker(stage.mediaType, stage.mediaUrl, truncate(text, 1024)), null);
  } else {
    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
      messaging_product: "whatsapp", to: phone, type: "text",
      text: { body: text, preview_url: false },
    }));
    messageId = data.messages?.[0]?.id || null;
    await saveConversationMessage(clientId, phone, "assistant", text, null);
  }

  await logReengagementStageSent(clientId, phone, stageIndex, messageId);
  addLog("reengagement_sent", `Estágio ${stageIndex + 1} enviado para ${phone} (tenant ${clientId}).`, {
    stageIndex, hoursAfter: stage.hoursAfter, hasMedia: Boolean(stage.mediaUrl),
  });
}

// Varredura completa: para cada tenant ativo com estágios configurados, busca
// candidatos e dispara o PRÓXIMO estágio ainda não enviado, se o tempo de
// silêncio (baseado na ÚLTIMA MENSAGEM REAL DO CLIENTE) já cumprir a condição.
async function runReengagementSweep() {
  if (!reengagementEnabled) return { checked: 0, sent: 0 };
  const tenants = await getTenants();
  let checked = 0;
  let sent = 0;

  for (const tenant of tenants.filter((t) => t.active)) {
    const stages = parseReengagementStages(tenant);
    if (!stages.length) continue; // tenant não configurou -> zero comportamento novo

    const candidates = await fetchReengagementCandidates(tenant.client_id, 50);
    for (const row of candidates) {
      checked += 1;
      if (!isNegotiationActive(row)) continue;
      if (!row.last_user_message_at) continue; // nunca houve mensagem do cliente: não dá pra medir silêncio
      if (await isPhoneInHumanAttendance(row.phone)) continue; // humano assumiu -> não interferir

      const nextIndex = row.last_stage_sent === null ? 0 : Number(row.last_stage_sent) + 1;
      if (nextIndex >= stages.length) continue; // já passou por todos os estágios configurados

      const stage = stages[nextIndex];
      const elapsedHours = (Date.now() - new Date(row.last_user_message_at).getTime()) / 3600000;
      if (elapsedHours < stage.hoursAfter) continue;

      try {
        await sendReengagementStage(tenant, row, nextIndex, stage);
        sent += 1;
      } catch (error) {
        addLog("reengagement_error", `Falha ao enviar reengajamento para ${row.phone}.`, error.response?.data || error.message);
      }
    }
  }

  return { checked, sent };
}

async function upsertTenant({
  clientId, wpUrl, apiKey, active = 1, companyName, companyDescription, siteUrl, catalogUrl, links,
  whatsappPhoneNumberId, whatsappAccessToken, whatsappAppSecret, whatsappBusinessAccountId,
  reengagementStages,
}) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  const linksJson = links ? JSON.stringify(links) : null;
  const reengagementStagesJson = Array.isArray(reengagementStages) ? JSON.stringify(reengagementStages) : null;
  await pool.execute(
    `INSERT INTO \`${getTableName("tenants")}\` (client_id, wp_url, api_key, active, company_name, company_description, site_url, catalog_url, links_json,
       whatsapp_phone_number_id, whatsapp_access_token, whatsapp_app_secret, whatsapp_business_account_id, reengagement_stages_json)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE wp_url = VALUES(wp_url), api_key = VALUES(api_key), active = VALUES(active),
       company_name = VALUES(company_name), company_description = VALUES(company_description),
       site_url = VALUES(site_url), catalog_url = VALUES(catalog_url), links_json = VALUES(links_json),
       whatsapp_phone_number_id = VALUES(whatsapp_phone_number_id), whatsapp_access_token = VALUES(whatsapp_access_token),
       whatsapp_app_secret = VALUES(whatsapp_app_secret), whatsapp_business_account_id = VALUES(whatsapp_business_account_id),
       reengagement_stages_json = VALUES(reengagement_stages_json)`,
    [
      clientId, wpUrl, apiKey, active ? 1 : 0, companyName || null, companyDescription || null, siteUrl || null, catalogUrl || null, linksJson,
      whatsappPhoneNumberId || null, whatsappAccessToken || null, whatsappAppSecret || null, whatsappBusinessAccountId || null, reengagementStagesJson,
    ]
  );
}

async function deleteTenant(clientId) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  await pool.execute(`DELETE FROM \`${getTableName("tenants")}\` WHERE client_id = ?`, [clientId]);
}

async function getTenantById(clientId) {
  const pool = await getDbPool();
  if (!pool) return null;
  const [rows] = await pool.execute(
    `SELECT * FROM \`${getTableName("tenants")}\` WHERE client_id = ? AND active = 1`,
    [clientId]
  );
  return rows[0] || null;
}

// ── Identifica o tenant dono do numero oficial que recebeu a mensagem ────
async function getTenantByWhatsAppNumber(receivingPhoneNumberId) {
  const pool = await getDbPool();
  if (!pool || !receivingPhoneNumberId) return null;
  const [rows] = await pool.execute(
    `SELECT * FROM \`${getTableName("tenants")}\` WHERE whatsapp_phone_number_id = ? AND active = 1 LIMIT 1`,
    [receivingPhoneNumberId]
  );
  return rows[0] || null;
}

// ── CRUD: Agentes ──────────────────────────────────────────────────────
async function getAgents() {
  const pool = await getDbPool();
  if (!pool) return [];
  const [rows] = await pool.query(`SELECT * FROM \`${getTableName("agents")}\` ORDER BY id ASC`);
  return rows;
}

async function upsertAgent(data) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  const { id, name, prompt, keywords, assignedDomains, transferKeywords, transferNumber, icon, description, active, personaName, personaRole } = data;
  const kJson  = keywords ? JSON.stringify(keywords) : null;
  const adJson = assignedDomains ? JSON.stringify(assignedDomains) : null;
  const tkJson = transferKeywords ? JSON.stringify(transferKeywords) : null;
  const activeVal = active !== false ? 1 : 0;
  const promptVal = prompt || "";
  const personaNameVal = personaName || null;
  const personaRoleVal = personaRole || null;

  if (id) {
    await pool.execute(
      `UPDATE \`${getTableName("agents")}\`
       SET name=?, prompt=?, keywords_json=?, assigned_domains_json=?, transfer_keywords_json=?,
           transfer_number=?, icon=?, description=?, active=?, persona_name=?, persona_role=?
       WHERE id=?`,
      [name, promptVal, kJson, adJson, tkJson, transferNumber || null, icon || "🤖", description || null, activeVal, personaNameVal, personaRoleVal, id]
    );
    return;
  }

  // Busca agente existente pelo nome para não criar duplicata
  const [existing] = await pool.execute(
    `SELECT id FROM \`${getTableName("agents")}\` WHERE name = ? ORDER BY id DESC LIMIT 1`,
    [name]
  );

  if (existing.length > 0) {
    await pool.execute(
      `UPDATE \`${getTableName("agents")}\`
       SET prompt=?, keywords_json=?, assigned_domains_json=?, transfer_keywords_json=?,
           transfer_number=?, icon=?, description=?, active=?, persona_name=?, persona_role=?
       WHERE id=?`,
      [promptVal, kJson, adJson, tkJson, transferNumber || null, icon || "🤖", description || null, activeVal, personaNameVal, personaRoleVal, existing[0].id]
    );
  } else {
    await pool.execute(
      `INSERT INTO \`${getTableName("agents")}\`
         (name, prompt, keywords_json, assigned_domains_json, transfer_keywords_json, transfer_number, icon, description, active, persona_name, persona_role)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      [name, promptVal, kJson, adJson, tkJson, transferNumber || null, icon || "🤖", description || null, activeVal, personaNameVal, personaRoleVal]
    );
  }
}

async function deleteAgent(id) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  await pool.execute(`DELETE FROM \`${getTableName("agents")}\` WHERE id = ?`, [id]);
}

// ── CRUD: Knowledge Base ───────────────────────────────────────────────
async function getKnowledgeItems(agentId = null) {
  const pool = await getDbPool();
  if (!pool) return [];
  if (agentId) {
    const [rows] = await pool.execute(
      `SELECT * FROM \`${getTableName("knowledge_base")}\` WHERE (agent_id = ? OR agent_id IS NULL) AND active = 1 ORDER BY id ASC`,
      [agentId]
    );
    return rows;
  }
  const [rows] = await pool.query(`SELECT * FROM \`${getTableName("knowledge_base")}\` ORDER BY id ASC`);
  return rows;
}

async function upsertKnowledgeItem(data) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  const { id, agentId, title, content, keywords, active } = data;
  if (id) {
    await pool.execute(
      `UPDATE \`${getTableName("knowledge_base")}\` SET agent_id=?, title=?, content=?, keywords_json=?, active=? WHERE id=?`,
      [agentId || null, title, content, keywords ? JSON.stringify(keywords) : null, active !== false ? 1 : 0, id]
    );
  } else {
    await pool.execute(
      `INSERT INTO \`${getTableName("knowledge_base")}\` (agent_id, title, content, keywords_json, active) VALUES (?, ?, ?, ?, ?)`,
      [agentId || null, title, content, keywords ? JSON.stringify(keywords) : null, active !== false ? 1 : 0]
    );
  }
}

async function deleteKnowledgeItem(id) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  await pool.execute(`DELETE FROM \`${getTableName("knowledge_base")}\` WHERE id = ?`, [id]);
}

// ── CRUD: Conversas ────────────────────────────────────────────────────
async function getConversationHistory(clientId, phone, limit = 10) {
  const pool = await getDbPool();
  if (!pool) return [];
  const [rows] = await pool.execute(
    `SELECT id, role, message, agent_id, created_at FROM \`${getTableName("conversations")}\`
     WHERE client_id = ? AND phone = ?
     ORDER BY created_at DESC, id DESC LIMIT ?`,
    [clientId, phone, Number(limit)]
  );
  return rows.reverse();
}

async function saveConversationMessage(clientId, phone, role, message, agentId = null) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT INTO \`${getTableName("conversations")}\` (client_id, phone, role, message, agent_id, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
    [clientId, phone, role, message, agentId || null, nowMysql()]
  );
}

async function clearConversationHistory(phone, clientId = null) {
  const pool = await getDbPool();
  if (!pool) return;
  if (clientId) {
    await pool.execute(`DELETE FROM \`${getTableName("conversations")}\` WHERE phone = ? AND client_id = ?`, [phone, clientId]);
  } else {
    await pool.execute(`DELETE FROM \`${getTableName("conversations")}\` WHERE phone = ?`, [phone]);
  }
}

// ── IA: Resolução de tenant ────────────────────────────────────────────
async function resolveTenantForPhone(phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const mapTable = getTableName("phone_tenant_map");
  const [cached] = await pool.execute(`SELECT client_id FROM \`${mapTable}\` WHERE phone = ?`, [phone]);
  if (cached.length > 0) {
    return getTenantById(cached[0].client_id);
  }
  const tenants = await getTenants();
  for (const tenant of tenants.filter((t) => t.active)) {
    try {
      const ctx = await fetchLeadContextFromWP(tenant, phone);
      if (ctx && ctx.found) {
        await upsertPhoneTenantMapName(phone, tenant.client_id, ctx.name || null);
        return tenant;
      }
    } catch (_) { /* continua para o próximo tenant */ }
  }
  return null;
}

// ── Grava/atualiza phone → client_id/nome no mapa (usado pelo painel de atendimento) ──
async function upsertPhoneTenantMapName(phone, clientId, name) {
  const pool = await getDbPool();
  if (!pool) return;
  const mapTable = getTableName("phone_tenant_map");
  await pool.execute(
    `INSERT INTO \`${mapTable}\` (phone, client_id, lead_name) VALUES (?, ?, ?)
     ON DUPLICATE KEY UPDATE client_id=VALUES(client_id), lead_name=VALUES(lead_name)`,
    [phone, clientId, name || null]
  );
}

// ── Best-effort: preenche o nome do lead no mapa quando ainda não tem ──────
// Roda mesmo com a conversa em atendimento humano (a IA não passa por aqui nesse caso).
// Prioriza o nome do CRM (WordPress); se o cliente nunca virou lead lá (mensagem "fria"),
// usa o nome de perfil que o proprio WhatsApp manda em toda mensagem (contacts[].profile.name).
async function backfillLeadName(clientId, phone, profileName = null) {
  if (!clientId || clientId === "manual") return;
  try {
    const pool = await getDbPool();
    if (!pool) return;
    const mapTable = getTableName("phone_tenant_map");
    const [existing] = await pool.execute(`SELECT lead_name FROM \`${mapTable}\` WHERE phone = ?`, [phone]);
    if (existing.length && existing[0].lead_name) return;

    const tenant = await getTenantById(clientId);
    let name = null;
    if (tenant) {
      let ctx = await fetchLeadContextFromWP(tenant, phone).catch(() => null);
      if (!ctx?.found) ctx = await fetchLeadContextFromCache(clientId, phone).catch(() => null);
      if (ctx?.found && ctx.name) name = ctx.name;
    }
    if (!name && profileName) name = profileName;
    if (name) {
      await upsertPhoneTenantMapName(phone, clientId, name);
    }
  } catch (_) { /* best-effort, nunca deve quebrar o fluxo de mensagens */ }
}

// ── IA: Resolução de agente ────────────────────────────────────────────
function resolveAgentForTenant(clientId, allAgents, messageText) {
  const active = allAgents.filter((a) => a.active);
  const tenantSpecific = active.filter((a) => {
    const domains = safeJsonParse(a.assigned_domains_json) || [];
    return domains.length > 0 && domains.includes(clientId);
  });
  const globals = active.filter((a) => {
    const domains = safeJsonParse(a.assigned_domains_json) || [];
    return domains.length === 0;
  });
  const candidates = tenantSpecific.length > 0 ? tenantSpecific : globals;
  if (!candidates.length) return null;
  const msg = (messageText || "").toLowerCase();
  for (const agent of candidates) {
    const keywords = safeJsonParse(agent.keywords_json) || [];
    if (keywords.some((kw) => msg.includes(kw.toLowerCase()))) return agent;
  }
  return candidates[0];
}

// ── IA: Contexto do lead no WordPress ─────────────────────────────────
async function fetchLeadContextFromWP(tenant, phone) {
  if (!tenant?.wp_url || !tenant?.api_key) return null;
  const response = await axios.get(
    `${String(tenant.wp_url).replace(/\/$/, "")}/wp-json/alethe-crm/v1/lead-context`,
    {
      params: { phone },
      headers: { Authorization: `Bearer ${tenant.api_key}` },
      timeout: 10000,
    }
  );
  return response.data || null;
}

// ── IA: Contexto do lead no cache local da VPS ────────────────────────
async function fetchLeadContextFromCache(clientId, phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const phoneSuffix = String(phone).replace(/\D/g, "").slice(-9);
  const [rows] = await pool.execute(
    `SELECT * FROM \`${getTableName("leads_cache")}\`
     WHERE client_id = ? AND (phone = ? OR phone LIKE ?)
     ORDER BY last_synced_at DESC LIMIT 1`,
    [clientId, phone, `%${phoneSuffix}`]
  );
  if (!rows.length) return null;
  const lead = rows[0];
  return {
    found: true,
    phone: lead.phone,
    name: lead.name || null,
    email: lead.email || null,
    score: lead.score || 0,
    stage: lead.stage || null,
    utm_source: lead.utm_source || null,
    utm_medium: lead.utm_medium || null,
    utm_campaign: lead.utm_campaign || null,
    cart_abandoned: Boolean(lead.cart_abandoned),
    total_orders: lead.total_orders || 0,
    last_order_date: lead.last_order_date || null,
    last_order_product: lead.last_order_product || null,
    total_spent: lead.total_spent || 0,
    days_since_last_purchase: lead.days_since_last_purchase || null,
    visited_pages: safeJsonParse(lead.visited_pages_json) || [],
    qualification: safeJsonParse(lead.qualification_json) || null,
  };
}

// ── IA: Conhecimento relevante ─────────────────────────────────────────
function getRelevantKnowledge(items, messageText, limit = 5) {
  if (!items.length) return [];
  const msg = (messageText || "").toLowerCase();
  return items
    .filter((i) => i.active)
    .map((item) => {
      const keywords = safeJsonParse(item.keywords_json) || [];
      const score = keywords.filter((kw) => msg.includes(kw.toLowerCase())).length;
      return { item, score };
    })
    .sort((a, b) => b.score - a.score)
    .slice(0, limit)
    .map((e) => e.item);
}

// ── IA: Prompt personalizado ───────────────────────────────────────────
function buildPersonalizedPrompt(agent, lead, knowledgeItems, tools = {}, tenant = {}) {
  const basePrompt = (agent.prompt || "").trim();
  if (!basePrompt) return "";
  let prompt = "";  // começa vazio; basePrompt é inserido no final para máxima prioridade

  // ── Identidade do agente e da empresa (sempre presente, base anti-alucinação) ──
  const personaName = agent.persona_name || "";
  const personaRole = agent.persona_role || "";
  const companyName = tenant.company_name || "";
  const companyDescription = tenant.company_description || "";
  const siteUrl = tenant.site_url || "";
  const catalogUrl = tenant.catalog_url || "";
  const companyLinks = safeJsonParse(tenant.links_json) || [];

  if (personaName || personaRole || companyName) {
    prompt += "\n\n[IDENTIDADE]\n";
    if (personaName) {
      prompt += `Seu nome de atendimento é ${personaName}.\n`;
      prompt += `Sempre se apresente como ${personaName}${personaRole ? `, ${personaRole}` : ""}.\n`;
      prompt += `Quando perguntarem seu nome, responda "${personaName}" com naturalidade e simpatia.\n`;
      prompt += `Use um tom próximo e pessoal, como alguém da equipe — nunca frio ou genérico.\n`;
    }
    if (personaRole) prompt += `Função: ${personaRole}.\n`;
    if (companyName) prompt += `Você representa a empresa ${companyName}.\n`;
  }

  if (companyDescription) {
    prompt += `\n[SOBRE A EMPRESA]\n${companyDescription}\n`;
  }

  const officialLinks = [];
  if (siteUrl) officialLinks.push({ label: "Site", url: siteUrl });
  if (catalogUrl) officialLinks.push({ label: "Catálogo/Loja", url: catalogUrl });
  if (Array.isArray(companyLinks)) {
    companyLinks.forEach((l) => {
      if (l && l.url) officialLinks.push({ label: l.label || "Link", url: l.url });
    });
  }

  if (officialLinks.length > 0) {
    prompt += "\n[LINKS OFICIAIS — use exclusivamente estes links quando precisar enviar um link]\n";
    officialLinks.forEach((l) => { prompt += `• ${l.label}: ${l.url}\n`; });
  }

  prompt += "\n[REGRA DE LINKS — OBRIGATÓRIA]\nNUNCA invente, deduza ou complete uma URL. Use SOMENTE links que aparecem literalmente neste prompt (em LINKS OFICIAIS, PRODUTOS ENCONTRADOS ou PEDIDOS DO CLIENTE). Se o cliente pedir um link que não está disponível aqui, ofereça um dos LINKS OFICIAIS acima ou diga que vai verificar com a equipe e retornar — nunca crie uma URL nova.\n";

  // ── Perfil do lead (dados do WordPress) ──
  if (lead && lead.found) {
    prompt += "\n\n[PERFIL DO CLIENTE — use estas informações para personalizar TODA a conversa]\n";
    if (lead.name)  prompt += `Nome: ${lead.name}\n`;
    if (lead.score) prompt += `Engajamento: ${lead.score}/100\n`;
    if (lead.stage) prompt += `Estágio no funil: ${lead.stage}\n`;
    if (lead.utm_source) prompt += `Como chegou: ${lead.utm_source}${lead.utm_campaign ? ` / ${lead.utm_campaign}` : ""}\n`;
    if (lead.qualification?.profile) prompt += `Perfil: ${lead.qualification.profile}${lead.qualification.has_store ? " (tem loja)" : ""}\n`;

    prompt += "\n[HISTÓRICO DE COMPRAS]\n";
    if (Number(lead.total_orders) > 0) {
      prompt += `Total de pedidos: ${lead.total_orders}`;
      if (lead.total_spent) prompt += ` | Valor total: R$${lead.total_spent}`;
      prompt += "\n";
      if (lead.last_order_product) prompt += `Último produto comprado: ${lead.last_order_product}\n`;
      if (lead.last_order_date)    prompt += `Data da última compra: ${lead.last_order_date}\n`;
      if (lead.days_since_last_purchase != null) prompt += `Dias desde a última compra: ${lead.days_since_last_purchase} dias\n`;
    } else {
      prompt += "Este cliente ainda NÃO realizou nenhuma compra. Seu objetivo é ajudá-lo a fazer a primeira compra.\n";
    }

    prompt += "\n[COMPORTAMENTO RECENTE]\n";
    if (lead.cart_abandoned)   prompt += "⚠️ Tem carrinho abandonado — iniciou o checkout mas não finalizou.\n";
    if (lead.visited_checkout) prompt += "⚠️ Visitou a página de finalizar compra mas não pagou.\n";
    if (Array.isArray(lead.visited_pages) && lead.visited_pages.length) {
      prompt += `Produtos visitados: ${lead.visited_pages.slice(0, 5).join(", ")}\n`;
    }
    // Timeline completa de navegação (últimas 10 ações)
    if (Array.isArray(lead.timeline) && lead.timeline.length > 0) {
      prompt += "\n[HISTÓRICO DE NAVEGAÇÃO — do mais recente ao mais antigo]\n";
      lead.timeline.slice(0, 10).forEach((item) => {
        prompt += `• ${item.date} — ${item.action}\n`;
      });
    }
  } else {
    prompt += "\n\n[CLIENTE]\nCliente ainda não identificado no sistema. Tente entender o que ele busca.\n";
  }

  // ── Base de conhecimento ──
  if (knowledgeItems.length > 0) {
    prompt += "\n[BASE DE CONHECIMENTO — use como referência para responder com precisão]\n";
    for (const item of knowledgeItems) {
      prompt += `### ${item.title}\n${item.content}\n\n`;
    }
  }

  // ── Resultados das ferramentas (dados em tempo real) ──
  if (tools.products?.length) {
    prompt += "\n[PRODUTOS ENCONTRADOS — dados reais do WooCommerce, use estes e não invente]\n";
    tools.products.forEach((p) => {
      prompt += `• ${p.name} — ${p.price_formatted}`;
      if (p.on_sale && p.regular_price) prompt += ` (de ${p.regular_price})`;
      prompt += p.in_stock ? ` ✅ em estoque` : ` ❌ fora de estoque`;
      if (p.stock_quantity) prompt += ` (${p.stock_quantity} unidades)`;
      prompt += `\n  🔗 ${p.url}\n`;
      if (p.short_description) prompt += `  ${p.short_description.slice(0, 120)}\n`;
      if (p.variations?.length) {
        prompt += `  Variações disponíveis:\n`;
        p.variations.forEach((v) => { prompt += `    - ${v.name}: ${v.price_formatted}${v.in_stock ? "" : " (sem estoque)"}\n`; });
      }
    });
    prompt += "IMPORTANTE: Use exatamente os preços e links acima. Nunca invente preço.\n";
  }

  if (tools.orders?.length) {
    prompt += "\n[PEDIDOS DO CLIENTE — dados reais]\n";
    tools.orders.forEach((o) => {
      prompt += `• Pedido #${o.number} — ${o.status_label} — ${o.total} (${o.date})\n`;
      prompt += `  Itens: ${(o.items || []).join(", ")}\n`;
      prompt += `  Frete: ${o.shipping_method}\n`;
      if (o.tracking_code) {
        prompt += `  🚚 Rastreio: ${o.tracking_code}\n`;
        prompt += `  🔗 Link de rastreio: ${o.tracking_url}\n`;
      } else {
        prompt += `  Rastreio: ainda não disponível\n`;
      }
      if (o.payment_url) prompt += `  💳 Link de pagamento: ${o.payment_url}\n`;
    });
  }

  if (tools.no_orders) {
    prompt += "\n[PEDIDOS] Nenhum pedido encontrado para este cliente.\n";
  }

  if (tools.needs_email) {
    prompt += "\n[AÇÃO NECESSÁRIA] Para consultar pedidos e rastreio, peça o e-mail cadastrado do cliente para verificar a identidade antes de mostrar qualquer dado de pedido.\n";
  }

  if (tools.ask_quantity && tools.purchase_product) {
    const p = tools.purchase_product;
    prompt += `\n[AÇÃO] O cliente selecionou *${p.name}* (${p.price_formatted}). Já foram enviados botões de quantidade [1] [2] [3]. Aguarde a seleção — NÃO repita a pergunta de quantidade.\n`;
  }

  if (tools.needs_email_for_order && tools.purchase_product) {
    const p = tools.purchase_product;
    const qty = tools.purchase_qty || 1;
    const total = (parseFloat(String(p.price || "0").replace(",", ".")) * qty).toFixed(2).replace(".", ",");
    prompt += `\n[PEDIDO AGUARDANDO E-MAIL]\nProduto: ${p.name} x${qty} — Total: R$ ${total}\n`;
    prompt += `Diga exatamente isso:\n"📋 *RESUMO DO SEU PEDIDO*\n• ${p.name} x${qty}\n• Total: *R$ ${total}*\n\n✉️ *INFORME SEU E-MAIL CADASTRADO* para confirmar e receber o link de pagamento:"\nNão adicione mais texto. Aguarde o e-mail.\n`;
  }

  if (tools.needs_address && tools.purchase_product) {
    const p = tools.purchase_product;
    const qty = tools.purchase_qty || 1;
    prompt += `\n[PEDIDO — FALTA ENDEREÇO]\nProduto: ${p.name} x${qty}\n`;
    prompt += `Diga exatamente isso:\n"📋 Show! Só preciso do seu endereço pra calcular o frete certinho.\n📍 Pode me mandar seu *CEP*? Se não souber, me manda o endereço completo (rua, número, complemento, bairro, cidade e UF)."\nNão adicione mais texto. Aguarde a resposta.\n`;
  }

  if (tools.needs_address_number && tools.resolved_cep_address) {
    const a = tools.resolved_cep_address;
    prompt += `\n[ENDEREÇO — FALTA NÚMERO]\nEndereço encontrado pelo CEP: ${a.address_1}, ${a.neighborhood} — ${a.city}/${a.state}\n`;
    prompt += `Diga exatamente isso:\n"📍 Endereço encontrado: ${a.address_1}, ${a.neighborhood} — ${a.city}/${a.state}.\nMe confirma o *número* da casa e o *complemento* (se tiver)?"\nNão adicione mais texto. Aguarde a resposta.\n`;
  }

  if (tools.cep_not_found) {
    prompt += `\n[CEP NÃO ENCONTRADO]\nDiga exatamente isso:\n"❌ Não encontrei esse CEP. Pode me mandar o endereço completo? (rua, número, complemento, bairro, cidade e UF)"\nNão adicione mais texto.\n`;
  }

  if (tools.address_parse_failed) {
    prompt += `\n[ENDEREÇO NÃO ENTENDIDO]\nDiga exatamente isso:\n"Não consegui entender o endereço 😅 Pode mandar separado por vírgula, assim: Rua, número, complemento, bairro, cidade, UF?"\nNão adicione mais texto.\n`;
  }

  if (tools.order_failed) {
    prompt += "\n[AVISO] Não foi possível criar o pedido automaticamente. Oriente o cliente a acessar o site para finalizar a compra ou ofereça transferir para atendimento humano.\n";
  }

  if (tools.email_not_found) {
    prompt += "\n[VERIFICAÇÃO FALHOU] O e-mail informado não confere com o cadastro. Peça para verificar o e-mail ou ofereça criar um novo cadastro.\n";
  }

  if (tools.order_created) {
    const oc = tools.order_created;
    prompt += `\n[PEDIDO CRIADO] Pedido #${oc.order_number} criado com sucesso!\nTotal: ${oc.total}\n`;
    if (tools.shipping_quote) {
      prompt += `Frete: ${tools.shipping_quote.label} — ${tools.shipping_quote.cost_formatted}\n`;
    } else if (tools.shipping_unavailable) {
      prompt += `Frete: não foi possível calcular automaticamente — informe isso ao cliente com naturalidade e ofereça confirmar o frete à parte, ou transferir para atendimento humano se ele preferir confirmar antes de pagar.\n`;
    }
    prompt += `Itens: ${(oc.items || []).join(", ")}\n💳 Link de pagamento: ${oc.payment_url}\nDiga ao cliente que o pedido foi criado, informe o frete (se houver) e envie o link para ele pagar.\n`;
  }

  // ── Instrução de contexto de conversa ──
  if (tools.cart?.length) {
    prompt += "\n[CARRINHO ATUAL — pedidos pendentes do cliente]\n";
    tools.cart.forEach((o) => {
      prompt += `• Pedido #${o.number} — ${o.total} (${o.created})\n`;
      (o.items || []).forEach((i) => { prompt += `  - ${i.name} x${i.qty} → ${i.subtotal}\n`; });
      prompt += `  💳 Link para pagar: ${o.payment_url}\n`;
    });
  }
  if (tools.cart_empty) {
    prompt += "\n[CARRINHO] Nenhum pedido pendente. O carrinho está vazio.\n";
  }
  if (tools.cart_cleared) {
    prompt += `\n[CARRINHO LIMPO] ${tools.cart_cleared.message} Informe ao cliente que o carrinho foi esvaziado.\n`;
  }
  if (tools.cart_clear_failed) {
    prompt += "\n[AVISO] Não foi possível limpar o carrinho. Peça ao cliente para tentar de novo.\n";
  }

  // ── Prompt base do agente — inserido por último para ter máxima prioridade ──
  prompt += `\n\n[MISSÃO E COMPORTAMENTO DO AGENTE — siga à risca, tem prioridade sobre tudo acima]\n${basePrompt}\n`;

  prompt += "\n[FORMATAÇÃO — OBRIGATÓRIA]\n";
  prompt += "Escreva exatamente como uma pessoa real escreveria no WhatsApp:\n";
  prompt += "• Frases curtas e naturais\n";
  prompt += "• NUNCA use markdown: sem **, sem #, sem ---, sem _ para itálico\n";
  prompt += "• Para negrito use *palavra* (apenas um asterisco de cada lado)\n";
  prompt += "• Para listas use • ou números, não -\n";
  prompt += "• Máximo 3-4 frases por parágrafo, UMA linha em branco entre parágrafos\n";

  prompt += "\n[INSTRUÇÃO DE CONTEXTO]\nO histórico das últimas mensagens trocadas com este cliente aparece abaixo (do mais antigo ao mais recente). Leia tudo antes de responder para manter coerência e não repetir informações já ditas.\n";

  return prompt;
}

// ── IA: Chamada direta ao Gemini ───────────────────────────────────────
async function callGeminiDirect(apiKey, systemPrompt, history, userMessage, audioBase64 = null, audioMimeType = null) {
  const contents = [];
  for (const msg of history) {
    contents.push({
      role: msg.role === "assistant" ? "model" : "user",
      parts: [{ text: msg.message }],
    });
  }
  const userParts = [];
  if (audioBase64 && audioMimeType) {
    userParts.push({ inlineData: { mimeType: audioMimeType, data: audioBase64 } });
    userParts.push({ text: "Transcreva e responda ao áudio como se fosse uma mensagem de texto do cliente." });
  } else {
    userParts.push({ text: userMessage || " " });
  }
  contents.push({ role: "user", parts: userParts });
  const geminiBody = {
    contents,
    generationConfig: { temperature: 0.4, maxOutputTokens: 2048 },
  };
  if (systemPrompt) {
    geminiBody.systemInstruction = { parts: [{ text: systemPrompt }] };
  }
  const response = await axios.post(
    `https://generativelanguage.googleapis.com/v1beta/models/${geminiModel}:generateContent?key=${apiKey}`,
    geminiBody,
    { timeout: 30000 }
  );
  const candidate = response.data?.candidates?.[0];
  if (candidate?.finishReason === "MAX_TOKENS") {
    addLog("assistant_truncated", "Resposta da IA cortada por limite de tokens (maxOutputTokens).", { userMessage });
  }
  return candidate?.content?.parts?.[0]?.text || null;
}

// ── Atendimento humano ────────────────────────────────────────────────
async function isPhoneInHumanAttendance(phone) {
  const pool = await getDbPool();
  if (!pool) return false;
  const [rows] = await pool.execute(
    `SELECT 1 FROM \`${getTableName("human_attendance")}\` WHERE phone = ?`, [phone]
  );
  return rows.length > 0;
}

async function takeHumanAttendance(phone, clientId, attendantName) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT INTO \`${getTableName("human_attendance")}\` (phone, client_id, attendant_name)
     VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE attendant_name=VALUES(attendant_name), last_activity=NOW()`,
    [phone, clientId || null, attendantName || "Atendente"]
  );
}

async function releaseHumanAttendance(phone) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(`DELETE FROM \`${getTableName("human_attendance")}\` WHERE phone = ?`, [phone]);
}

// ── Atribuição de conversas a atendentes ───────────────────────────────
async function getAssignment(phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const [rows] = await pool.execute(
    `SELECT attendant_id, attendant_name, assigned_at, assigned_by_id, assigned_by_name
     FROM \`${getTableName("conversation_assignments")}\` WHERE phone = ?`, [phone]
  );
  return rows[0] || null;
}

async function clearAssignment(phone) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(`DELETE FROM \`${getTableName("conversation_assignments")}\` WHERE phone = ?`, [phone]);
}

async function setAssignment(phone, clientId, attendantId, attendantName, assignedById, assignedByName) {
  if (!attendantId) {
    await clearAssignment(phone);
    return;
  }
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT INTO \`${getTableName("conversation_assignments")}\`
       (phone, client_id, attendant_id, attendant_name, assigned_at, assigned_by_id, assigned_by_name)
     VALUES (?, ?, ?, ?, NOW(), ?, ?)
     ON DUPLICATE KEY UPDATE
       attendant_id = VALUES(attendant_id),
       attendant_name = VALUES(attendant_name),
       assigned_at = NOW(),
       assigned_by_id = VALUES(assigned_by_id),
       assigned_by_name = VALUES(assigned_by_name)`,
    [phone, clientId || null, attendantId, attendantName || null, assignedById || null, assignedByName || null]
  );
}

// ── Tags de conversa ────────────────────────────────────────────────────
async function getConversationTags(phone) {
  const pool = await getDbPool();
  if (!pool) return [];
  const [rows] = await pool.execute(
    `SELECT tag, color FROM \`${getTableName("conversation_tags")}\` WHERE phone = ? ORDER BY id`, [phone]
  );
  return rows;
}

async function getTagsForPhones(phones) {
  const map = new Map();
  if (!Array.isArray(phones) || phones.length === 0) return map;
  const pool = await getDbPool();
  if (!pool) return map;
  const placeholders = phones.map(() => "?").join(",");
  const [rows] = await pool.query(
    `SELECT phone, tag, color FROM \`${getTableName("conversation_tags")}\` WHERE phone IN (${placeholders}) ORDER BY id`,
    phones
  );
  for (const row of rows) {
    if (!map.has(row.phone)) map.set(row.phone, []);
    map.get(row.phone).push({ tag: row.tag, color: row.color });
  }
  return map;
}

async function addConversationTag(phone, clientId, tag, color, byId, byName) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT INTO \`${getTableName("conversation_tags")}\`
       (phone, client_id, tag, color, created_by_id, created_by_name)
     VALUES (?, ?, ?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE color = VALUES(color)`,
    [phone, clientId || null, tag, color || null, byId || null, byName || null]
  );
}

async function removeConversationTag(phone, tag) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `DELETE FROM \`${getTableName("conversation_tags")}\` WHERE phone = ? AND tag = ?`, [phone, tag]
  );
}

// ── Comentários internos de conversa ───────────────────────────────────
async function getConversationComments(phone, limit = 50) {
  const pool = await getDbPool();
  if (!pool) return [];
  const [rows] = await pool.execute(
    `SELECT id, comment, author_id, author_name, created_at
     FROM \`${getTableName("conversation_comments")}\`
     WHERE phone = ? ORDER BY created_at DESC, id DESC LIMIT ?`,
    [phone, Number(limit)]
  );
  return rows.reverse();
}

async function addConversationComment(phone, clientId, comment, authorId, authorName) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `INSERT INTO \`${getTableName("conversation_comments")}\`
       (phone, client_id, comment, author_id, author_name)
     VALUES (?, ?, ?, ?, ?)`,
    [phone, clientId || null, comment, authorId || null, authorName || null]
  );
}

// ── Foto manual da conversa ─────────────────────────────────────────────
async function getConversationPhoto(phone) {
  const pool = await getDbPool();
  if (!pool) return null;
  const [rows] = await pool.execute(
    `SELECT photo_url FROM \`${getTableName("conversation_photos")}\` WHERE phone = ?`, [phone]
  );
  return rows[0]?.photo_url || null;
}

async function setConversationPhoto(phone, photoUrl, byId, byName) {
  const pool = await getDbPool();
  if (!pool) return;
  if (!photoUrl) {
    await pool.execute(`DELETE FROM \`${getTableName("conversation_photos")}\` WHERE phone = ?`, [phone]);
    return;
  }
  await pool.execute(
    `INSERT INTO \`${getTableName("conversation_photos")}\` (phone, photo_url, updated_by_id, updated_by_name)
     VALUES (?, ?, ?, ?)
     ON DUPLICATE KEY UPDATE photo_url = VALUES(photo_url), updated_by_id = VALUES(updated_by_id), updated_by_name = VALUES(updated_by_name)`,
    [phone, photoUrl, byId || null, byName || null]
  );
}

async function getRecentConversations(clientId = null, limit = 50, options = {}) {
  if (!clientId) return [];
  const pool = await getDbPool();
  if (!pool) return [];
  const { attendantId = null, isManager = false } = options;
  const conversationsTable = getTableName("conversations");
  const attendanceTable    = getTableName("human_attendance");
  let sql = `
    SELECT
      c.client_id, c.phone,
      MAX(c.created_at) AS last_message_at,
      COUNT(*) AS total_messages,
      SUM(c.role = 'user') AS user_messages,
      (SELECT LEFT(message,120) FROM \`${conversationsTable}\` c2
       WHERE c2.phone = c.phone AND c2.client_id = c.client_id
       ORDER BY created_at DESC LIMIT 1) AS last_message,
      (SELECT role FROM \`${conversationsTable}\` c3
       WHERE c3.phone = c.phone AND c3.client_id = c.client_id
       ORDER BY created_at DESC LIMIT 1) AS last_role,
      m.lead_name,
      ha.attendant_name,
      IF(ha.phone IS NOT NULL, 1, 0) AS human_mode,
      ca.attendant_id AS assigned_attendant_id,
      ca.attendant_name AS assigned_attendant_name,
      cp.photo_url AS photo_url
    FROM \`${conversationsTable}\` c
    LEFT JOIN \`${getTableName("phone_tenant_map")}\` m ON m.phone = c.phone
    LEFT JOIN \`${attendanceTable}\` ha ON ha.phone = c.phone
    LEFT JOIN \`${getTableName("conversation_assignments")}\` ca ON ca.phone = c.phone
    LEFT JOIN \`${getTableName("conversation_photos")}\` cp ON cp.phone = c.phone`;
  const params = [];
  const where = [];
  if (clientId) { where.push("c.client_id = ?"); params.push(clientId); }
  if (attendantId && !isManager) {
    where.push("(ca.attendant_id = ? OR ca.attendant_id IS NULL)");
    params.push(Number(attendantId));
  }
  if (where.length) sql += " WHERE " + where.join(" AND ");
  sql += " GROUP BY c.client_id, c.phone ORDER BY last_message_at DESC LIMIT ?";
  params.push(Number(limit));
  const [rows] = await pool.execute(sql, params);

  const tagsMap = await getTagsForPhones(rows.map((r) => r.phone));
  for (const row of rows) {
    row.tags = tagsMap.get(row.phone) || [];
  }
  return rows;
}

// ── Estado de conversa (intenção, carrinho, verificação) ──────────────
async function getConvState(phone, clientId) {
  const pool = await getDbPool();
  if (!pool) return {};
  const [rows] = await pool.execute(
    `SELECT * FROM \`${getTableName("conversation_state")}\` WHERE phone=? AND client_id=?`,
    [phone, clientId]
  );
  const row = rows[0] || {};
  return {
    ...row,
    cart: safeJsonParse(row.cart_json) || [],
    context: safeJsonParse(row.context_json) || {},
  };
}

async function setConvState(phone, clientId, patch) {
  const pool = await getDbPool();
  if (!pool) return;
  const fields = {};
  if ('verified_email' in patch) fields.verified_email = patch.verified_email;
  if ('verified_customer_id' in patch) fields.verified_customer_id = patch.verified_customer_id;
  if ('verified_at' in patch) fields.verified_at = patch.verified_at;
  if ('awaiting' in patch) fields.awaiting = patch.awaiting;
  if ('last_order_id' in patch) fields.last_order_id = patch.last_order_id;
  if ('cart' in patch) fields.cart_json = JSON.stringify(patch.cart);
  if ('context' in patch) fields.context_json = JSON.stringify(patch.context);
  if (Object.keys(fields).length === 0) return;
  const setClauses = Object.keys(fields).map(k => `\`${k}\` = ?`).join(', ');
  const values = [...Object.values(fields), phone, clientId];
  await pool.execute(
    `INSERT INTO \`${getTableName("conversation_state")}\` (phone, client_id, ${Object.keys(fields).join(', ')})
     VALUES (?, ?, ${Object.keys(fields).map(() => '?').join(', ')})
     ON DUPLICATE KEY UPDATE ${setClauses}`,
    [phone, clientId, ...Object.values(fields), ...Object.values(fields)]
  );
}

async function clearConvState(phone, clientId) {
  const pool = await getDbPool();
  if (!pool) return;
  await pool.execute(
    `DELETE FROM \`${getTableName("conversation_state")}\` WHERE phone=? AND client_id=?`,
    [phone, clientId]
  );
}

// ── Detecção de intenção ────────────────────────────────────────────────
function detectIntent(message) {
  const m   = (message || "").toLowerCase().trim();
  const raw = m.replace(/[?!.,;:]/g, "").trim();

  // ── 0. Fechamento de venda — checado ANTES de rastreio/produto pra não ────
  // confundir "bora fechar o pedido" com consulta de rastreio, nem "vamos
  // fechar" com busca de produto (regra 10 trataria como nome de produto).
  if (/\b(fech(ar|a|ou|amos)|finaliz(ar|a|amos)|conclu(ir|o|ímos)|confirma(r)?\s+(o\s+)?pedido|bater\s+o\s+martelo|vamos\s+(nessa|fechar)|manda(r)?\s+(o\s+)?link\s+(de\s+)?(pagamento|do\s+pedido)|quero\s+pagar\s+agora)\b/i.test(m)) {
    return "confirm_selection";
  }

  // ── 1. Rastreio de pedido ─────────────────────────────────────────
  if (/\b(pedido|rastreio|rastreamento|entrega|chegou|cad[eê]|onde\s+(est[aá]|t[áa])\s+(meu|o)|meu\s+pedido|acompanhar|prazo\s+de\s+entrega|foi\s+enviado|saiu\s+pra\s+entrega|postaram)\b/i.test(m)) {
    return "order_inquiry";
  }

  // ── 2. Carrinho ──────────────────────────────────────────────────
  if (/\b(carrinho|pedidos?\s+pendentes?|o\s+que\s+(tem|tá)\s+n[oa]\s+(meu\s+)?carrinho)\b/i.test(m)) {
    return /\b(limpar|esvaziar|cancela|cancelar|remover|n[aã]o\s+quero\s+mais)\b/i.test(m) ? "cart_clear" : "cart_inquiry";
  }

  // ── 3. Compra explícita ───────────────────────────────────────────
  if (/\b(finalizar\s*(compra|pedido)|checkout|fazer\s+o\s+pedido|adicionar\s+ao\s+carrinho)\b|\bquero\s+(comprar|pedir|pagar)\b|\b\d+\s*(unidades?|peças?|kits?)\b/i.test(m)) {
    return "purchase_intent";
  }

  // ── 4. Confirmação curta (resposta ao bot) ───────────────────────
  if (/^(quero|sim|pode|pode\s+ser|isso|esse\s+mesmo|confirmo|ok|fechou|bora|add|adiciona|coloca|comprar|boa|exato|isso\s+mesmo|quero\s+sim|pode\s+sim)[\s!.]*$/.test(raw)) {
    return "confirm_selection";
  }

  // ── 5. Quantidade isolada ─────────────────────────────────────────
  if (/^\d{1,2}$/.test(raw) || /^(um|uma|dois|duas|tr[eê]s|quatro|cinco|seis|sete|oito|nove|dez)$/.test(raw)) {
    return "quantity_response";
  }

  // ── 6. Pergunta de preço/valor — REQUER PALAVRA DE PREÇO ─────────
  if (/\b(pre[çc]o|preco|quanto\s+cust|cust[ao]\b|quanto\s+(vale|[ée]|t[áa]|fica)|valor|vlr\b|barato|caro|promoç|desconto|sai\s+por)\b/i.test(m)) {
    return "product_inquiry";
  }

  // ── 7. Disponibilidade — REQUER PALAVRA DE DISPONIBILIDADE ───────
  if (/\b(dispon[ií]vel|em\s+estoque|tem\s+disponível|voc[eê]s?\s+t[eê]m\b|vcs\s+tem\b)\b/i.test(m)) {
    return "product_inquiry";
  }

  // ── 8. Categoria de produto — palavras específicas de perfumaria ──
  if (/\b(perfume|parfum|fragrân\w*|eau\s+de\s+(parfum|toilette|cologne)|edp\b|edt\b|edc\b|miniatura|decant|body\s+splash|colônia|colonia)\b|\b\d{2,3}\s*ml\b/i.test(m)) {
    return "product_inquiry";
  }

  // ── 9. Solicitação de foto/link ───────────────────────────────────
  if (/\b(me\s+manda|manda\s+a|mostra)\b.{0,20}\b(foto|imagem|link|produto)\b|\blink\s+d[oa]\s+(produto|perfume)\b/i.test(m)) {
    return "product_inquiry";
  }

  // ── 10. Nome de produto isolado (conservador) ─────────────────────
  // Só detecta como produto se: 2-4 palavras E nenhuma delas é conversacional
  // Ex: "asad elixir" ✅ | "la vie est belle" ✅ | "ola tudo bem" ❌
  const words = raw.split(/\s+/).filter(Boolean);
  const CONVERSATIONAL = new Set([
    "oi","ola","olá","hey","eae","bom","boa","bem","tudo","graças","obrigado","obrigada",
    "obg","vlw","valeu","ok","certo","sim","não","nao","pode","quero","preciso","gosto",
    "adoro","seria","ajuda","mais","outro","outra","coisa","aqui","lá","so","só","também",
    "tbm","pra","pro","quando","onde","quem","porque","qual","quais","posso","consigo",
    "tenho","vou","estou","como","vai","que","tal","me","meu","minha","seu","sua",
    "um","uma","uns","umas","de","do","da","dos","das","em","no","na","e","é","a","o",
    "as","os","por","para","com","sem","mas","se","já","né","ué","hm","ah","ih","ih",
    "oba","wow","uau","nossa","legal","show","blz","beleza","isso","esse","essa",
    "esses","essas","este","esta","estes","estas","aquele","aquela","muito","pouco",
    "tô","tá","ta","né","hein","heim","cara","mano","gente","pessoal","amiga","amigo",
    "bora","fechar","fecha","fechou","finalizar","finaliza","confirma","confirmar","vamos","nessa"
  ]);
  if (words.length >= 2 && words.length <= 4) {
    const allProductWords = words.every(w => !CONVERSATIONAL.has(w.toLowerCase()) && w.length >= 2);
    if (allProductWords) return "product_inquiry";
  }

  return "conversational";
}

// ── Funções que chamam as ferramentas no WordPress ──────────────────────
async function wpToolCall(tenant, path, method = "GET", body = null) {
  if (!tenant?.wp_url || !tenant?.api_key) return null;
  try {
    const opts = {
      method,
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${tenant.api_key}` },
      timeout: 12000,
    };
    if (body && method !== "GET") opts.data = body;
    const url = `${String(tenant.wp_url).replace(/\/$/, "")}/wp-json/alethe-crm/v1${path}`;
    const response = method === "GET"
      ? await axios.get(url, { headers: opts.headers, timeout: opts.timeout })
      : await axios.post(url, body, { headers: opts.headers, timeout: opts.timeout });
    return response.data;
  } catch (_) { return null; }
}

async function searchProducts(tenant, query) {
  if (!query || query.length < 2) return null;

  // Normaliza acentos para melhorar match com WooCommerce
  const normalize = (s) => s.normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase().trim();

  // Tentativa 1: query completa
  let data = await wpToolCall(tenant, `/product-search?q=${encodeURIComponent(query)}&limit=5`);
  if (data?.products?.length) return data;

  // Tentativa 2: query normalizada sem acentos
  const normQ = normalize(query);
  if (normQ !== query.toLowerCase()) {
    data = await wpToolCall(tenant, `/product-search?q=${encodeURIComponent(normQ)}&limit=5`);
    if (data?.products?.length) return data;
  }

  // Tentativa 3: palavras com 4+ chars separadas (typo tolerance)
  const words = query.split(/\s+/).filter((w) => w.length >= 4);
  if (words.length > 1) {
    // Tenta com as 2 palavras mais longas (provavelmente nome da marca/produto)
    const top2 = words.sort((a, b) => b.length - a.length).slice(0, 2).join(" ");
    data = await wpToolCall(tenant, `/product-search?q=${encodeURIComponent(top2)}&limit=5`);
    if (data?.products?.length) return data;
  }

  // Tentativa 4: só a palavra mais longa (última chance — handle de typos pesados)
  if (words.length > 0) {
    const longest = words.reduce((a, b) => (a.length > b.length ? a : b));
    if (longest.length >= 4) {
      data = await wpToolCall(tenant, `/product-search?q=${encodeURIComponent(longest)}&limit=5`);
    }
  }

  return data;
}

async function getOrderTracking(tenant, phone, email) {
  const params = [];
  if (phone) params.push(`phone=${encodeURIComponent(phone)}`);
  if (email) params.push(`email=${encodeURIComponent(email)}`);
  if (!params.length) return null;
  return wpToolCall(tenant, `/order-tracking?${params.join("&")}`);
}

async function verifyCustomer(tenant, phone, email) {
  return wpToolCall(tenant, "/customer-verify", "POST", { phone, email });
}

async function createOrder(tenant, phone, email, name, items, address = null, shipping = null) {
  return wpToolCall(tenant, "/create-order", "POST", { phone, email, name, items, address, shipping });
}

// ── CEP → endereço (ViaCEP, consulta pública direta, sem passar pelo WordPress) ──
async function lookupCep(cep) {
  const clean = String(cep || "").replace(/\D/g, "");
  if (clean.length !== 8) return null;
  try {
    const { data } = await axios.get(`https://viacep.com.br/ws/${clean}/json/`, { timeout: 8000 });
    if (!data || data.erro) return null;
    return {
      postcode: clean,
      address_1: data.logradouro || "",
      neighborhood: data.bairro || "",
      city: data.localidade || "",
      state: data.uf || "",
      country: "BR",
    };
  } catch (_) { return null; }
}

// ── Cotação de frete — wrapper de /shipping-quote (usa shipping zones da loja) ──
async function getShippingQuote(tenant, address, items) {
  return wpToolCall(tenant, "/shipping-quote", "POST", {
    items: items.map((i) => ({ product_id: i.product_id, quantity: i.quantity })),
    destination: {
      postcode: address?.postcode || "",
      state: address?.state || "",
      city: address?.city || "",
      country: address?.country || "BR",
    },
  });
}

// ── Resolve frete (se possível) e cria o pedido; senão inicia coleta de endereço ──
// product: {id, name, price_formatted?}  |  qty: number
// waPhone: sempre message.from — é a MESMA chave usada por getConvState/setConvState em todo o
// resto do handler. billingPhone pode ser leadContext?.phone (usado só como metadado no pedido
// WooCommerce) e não deve ser usado pra gravar estado, senão a leitura seguinte (sempre por
// message.from) não encontra o awaiting/context gravado aqui.
async function resolveShippingAndCreateOrder(tenant, waPhone, billingPhone, email, name, product, qty, convState) {
  const items = [{ product_id: product.id, quantity: qty }];
  const address = convState.context?.shipping_address || null;

  if (!address || !address.postcode) {
    // Ainda não temos CEP resolvido — inicia a coleta de endereço
    await setConvState(waPhone, tenant.client_id, {
      awaiting: "cep_or_address",
      context: {
        ...(convState.context || {}),
        pending_order: { product_id: product.id, product_name: product.name, price: product.price_formatted || null, quantity: qty },
      },
    }).catch(() => {});
    return { needs_address: true, purchase_product: product, purchase_qty: qty };
  }

  const quote = await getShippingQuote(tenant, address, items).catch(() => null);

  if (quote?.success && quote.cheapest) {
    const orderData = await createOrder(tenant, billingPhone, email, name, items, address, {
      method_id: quote.cheapest.method_id,
      label: quote.cheapest.label,
      cost: quote.cheapest.cost,
    }).catch(() => null);

    if (orderData?.success) {
      await setConvState(waPhone, tenant.client_id, {
        awaiting: null,
        context: { ...(convState.context || {}), pending_order: null, shipping_selected: quote.cheapest },
      }).catch(() => {});
      await clearReengagementLog(tenant.client_id, waPhone).catch(() => {});
      return { order_created: orderData, shipping_quote: quote.cheapest };
    }
    return { order_failed: true };
  }

  // ── FALLBACK GRACIOSO ── frete não configurado / /shipping-quote falhou ou vazio:
  // cria o pedido do jeito de hoje (sem frete), só avisa que o frete não pôde ser calculado.
  const orderData = await createOrder(tenant, billingPhone, email, name, items).catch(() => null);
  if (orderData?.success) {
    await setConvState(waPhone, tenant.client_id, { awaiting: null, context: { ...(convState.context || {}), pending_order: null } }).catch(() => {});
    await clearReengagementLog(tenant.client_id, waPhone).catch(() => {});
    return { order_created: orderData, shipping_unavailable: true };
  }
  return { order_failed: true };
}

// ── Extrai possíveis nomes de produtos da mensagem (heurística simples) ──
function extractProductQuery(message) {
  const m = (message || "").toLowerCase();
  const cleaned = m
    .replace(/\b(pre[çc]o|preco|quanto|cust\w*|valor|quero|me\s+manda|link|enviar?|informa\w*|qual|quais|como|sobre|ver|mostra\w*|diz\w*|fala\w*|passa\w*|sabe\w*|consegue\w*|pode\w*|existe\w*|manda\w*|voc[eê]\s+tem|tem\s+esse|tem\s+essa|t[áa]\b|comprar|pedir|encomendar|adicionar|finalizar|pedido|carrinho)\b/gi, "")
    .replace(/\b(\d+\s*)?(unidade|peça|kit|item|exemplar|par)s?\b/gi, "")
    .replace(/\b(um|uma|dois|duas|tr[eê]s|quatro|cinco|seis|sete|oito|nove|dez)\b/gi, "")
    .replace(/\b\d+\b/g, "")
    .replace(/\b(oi|ol[áa]|boa\s+tarde|boa\s+noite|bom\s+dia|tudo\s+bem|pfv|pf|por\s+favor|obrigad[oa])\b/gi, "")
    .replace(/\b(o|a|os|as|um|uma|do|da|de|dos|das|em|no|na|nos|nas|por|para|com|sem|que|eu|voce|me|meu|minha|seu|sua|esse|esta|este|essa)\b/gi, "")
    .replace(/[?!.,;:]/g, "").replace(/\s+/g, " ").trim();
  return cleaned.slice(0, 60);
}

// ── Extrai quantidade da mensagem ─────────────────────────────────────
function extractQuantity(message) {
  const m = message || "";
  // "2 unidades", "3 kits", "quero 4", "2x", "duas", "três"
  const numMap = { uma: 1, dois: 2, duas: 2, três: 3, tres: 3, quatro: 4, cinco: 5, seis: 6, sete: 7, oito: 8, nove: 9, dez: 10 };
  const numWord = m.toLowerCase().match(/\b(uma|dois|duas|tr[eê]s|quatro|cinco|seis|sete|oito|nove|dez)\b/i);
  if (numWord) return numMap[numWord[1].toLowerCase()] || 1;
  const numMatch = m.match(/\b(\d+)\s*(x\b|unidade|peça|kit|item|exemplar|par)s?/i) || m.match(/\b(\d+)\b/);
  const qty = numMatch ? parseInt(numMatch[1]) : 1;
  return Math.min(Math.max(qty, 1), 99);
}

// ── Extrai endereço manual em texto livre (heurística: campos separados por vírgula) ──
const BR_STATES = ["AC","AL","AP","AM","BA","CE","DF","ES","GO","MA","MT","MS","MG","PA","PB","PR","PE","PI","RJ","RN","RS","RO","RR","SC","SP","SE","TO"];

function parseManualAddress(text) {
  const parts = String(text || "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!parts.length) return null;

  let state = null, stateIdx = -1;
  for (let i = parts.length - 1; i >= 0; i--) {
    const tok = parts[i].toUpperCase().replace(/[^A-Z]/g, "");
    if (BR_STATES.includes(tok)) { state = tok; stateIdx = i; break; }
  }
  const city = stateIdx > 0 ? parts[stateIdx - 1] : (parts[parts.length - 2] || null);
  const remaining = parts.filter((p, i) => i !== stateIdx && p !== city);

  if (!state && !city) return null; // não deu pra identificar nada útil
  return {
    address_1: remaining[0] || parts[0] || "",
    number: (remaining[1] || "").match(/\d+/)?.[0] || null,
    complement: remaining[2] || null,
    neighborhood: remaining[3] || null,
    city: city || "",
    state: state || "",
    country: "BR",
    postcode: null,
    source: "manual",
  };
}

// ── Executa ferramentas baseado na intenção ────────────────────────────
// waPhone: telefone do WhatsApp (message.from) — usado só para gravar convState com a
// chave correta (a mesma usada por getConvState); "message" aqui é o texto da mensagem, não
// o objeto do webhook, por isso não dá pra tirar o telefone dele.
async function executeTools(intent, message, tenant, leadContext, convState, waPhone) {
  const results = { intent };

  // ── Consulta de produto ──────────────────────────────────────────
  if (intent === "product_inquiry" || intent === "purchase_intent") {
    const query = extractProductQuery(message);
    if (query.length >= 2) {
      const data = await searchProducts(tenant, query);
      if (data?.products?.length) {
        results.products = data.products;
        // Salva últimos produtos no estado para uso posterior
        await setConvState(message.from || leadContext?.phone || "", tenant.client_id, {
          context: { ...(convState.context || {}), last_products: data.products },
        }).catch(() => {});
      }
    }
    // Fallback: usa produto do contexto se a busca não encontrou nada
    if (!results.products?.length) {
      const ctxProduct = convState.context?.selected_product || convState.context?.last_products?.[0];
      if (ctxProduct) results.products = [ctxProduct];
    }
  }

  // ── Confirmação de seleção anterior ─────────────────────────────
  if (intent === "confirm_selection" || intent === "quantity_response") {
    const ctxProduct = convState.context?.selected_product || convState.context?.last_products?.[0];
    if (ctxProduct) {
      results.products = [ctxProduct];
      // Força como purchase_intent
      if (intent === "confirm_selection") {
        results.confirm_for_purchase = true;
      }
    }
  }

  // ── Intenção de compra / confirmação / quantidade ───────────────
  const isPurchaseFlow = intent === "purchase_intent" || intent === "confirm_selection" ||
    (intent === "quantity_response" && convState.awaiting === "product_qty");

  if (isPurchaseFlow && results.products?.length > 0) {
    const qty     = extractQuantity(message) || (intent === "confirm_selection" ? 1 : 0);
    const product = convState.context?.selected_product || results.products[0];
    const phone   = leadContext?.phone || "";
    const name    = leadContext?.name || "";

    results.purchase_qty     = qty || 1;
    results.purchase_product = product;

    // Se não temos a quantidade ainda, pede via botões
    if (!qty && intent !== "quantity_response") {
      results.ask_quantity = true;
      await setConvState(phone || message, tenant.client_id, {
        awaiting: "product_qty",
        context: { ...(convState.context || {}), selected_product: product },
      }).catch(() => {});
      return results;
    }

    // Email SEMPRE obrigatório — usa apenas o verificado nesta sessão
    if (convState.verified_email) {
      const result = await resolveShippingAndCreateOrder(tenant, waPhone || phone, phone, convState.verified_email, name, product, qty, convState);
      Object.assign(results, result); // order_created | needs_address | order_failed (+ shipping_quote / shipping_unavailable)
    } else {
      // Pede confirmação de email (mesmo que já tenhamos o email do lead)
      results.needs_email_for_order = true;
      await setConvState(phone, tenant.client_id, {
        awaiting: "email_for_order",
        context: {
          pending_order: {
            product_id:   product.id,
            product_name: product.name,
            price:        product.price_formatted,
            quantity:     qty,
          },
        },
      }).catch(() => {});
    }
  }

  // ── Carrinho: ver pedidos pendentes ──────────────────────────────
  if (intent === "cart_inquiry") {
    const email = convState.verified_email || leadContext?.email;
    const phone = leadContext?.phone || null;
    if (email || phone) {
      const data = await wpToolCall(tenant, `/cart-status?email=${encodeURIComponent(email||"")}&phone=${encodeURIComponent(phone||"")}`);
      if (data?.found) results.cart = data.pending_orders;
      else results.cart_empty = true;
    } else {
      results.needs_email = true;
    }
  }

  // ── Carrinho: limpar pedidos pendentes ───────────────────────────
  if (intent === "cart_clear") {
    const email = convState.verified_email || leadContext?.email;
    const phone = leadContext?.phone || null;
    if (email || phone) {
      const data = await wpToolCall(tenant, "/cart-clear", "POST", {
        email: email || "", phone: phone || "",
      });
      if (data?.success) results.cart_cleared = data;
      else results.cart_clear_failed = true;
    } else {
      results.needs_email = true;
    }
  }

  // ── Rastreio/pedido ──────────────────────────────────────────────
  if (intent === "order_inquiry") {
    const email = convState.verified_email || leadContext?.email;
    const phone = leadContext?.phone || null;
    if (email || phone) {
      const data = await getOrderTracking(tenant, phone, email);
      if (data?.found) results.orders = data.orders;
      else results.no_orders = true;
    } else {
      results.needs_email = true;
    }
  }

  return results;
}

// ── Mensagens interativas: lista de produtos para seleção ─────────────
function truncate(str, max) {
  return String(str || "").slice(0, max);
}

async function sendProductSelectionMessage(phone, products, prompt = "Encontrei estas opções. Selecione a que deseja:") {
  const validProducts = products.slice(0, 10);

  if (validProducts.length <= 3) {
    // Botões (até 3)
    return sendWhatsAppRequest({
      messaging_product: "whatsapp",
      to: phone,
      type: "interactive",
      interactive: {
        type: "button",
        body: { text: truncate(prompt, 1024) },
        action: {
          buttons: validProducts.map((p) => ({
            type: "reply",
            reply: {
              id: `product_${p.id}`,
              title: truncate(p.name, 20),
            },
          })),
        },
      },
    });
  }

  // Lista (4-10 itens)
  return sendWhatsAppRequest({
    messaging_product: "whatsapp",
    to: phone,
    type: "interactive",
    interactive: {
      type: "list",
      header: { type: "text", text: "Produtos encontrados" },
      body: { text: truncate(prompt, 1024) },
      footer: { text: "Toque para selecionar" },
      action: {
        button: "Ver opções",
        sections: [{
          title: "Disponíveis",
          rows: validProducts.map((p) => ({
            id: `product_${p.id}`,
            title: truncate(p.name, 24),
            description: truncate(
              `${p.price_formatted}${p.on_sale && p.discount_percent ? " (" + p.discount_percent + " off)" : ""}${p.in_stock ? " ✅ estoque" : " ❌ esgotado"}`,
              72
            ),
          })),
        }],
      },
    },
  });
}

// ── Campanha: Sync de leads do WordPress ──────────────────────────────
async function syncLeadsFromWordPress(tenant) {
  const pool = await getDbPool();
  if (!pool || !tenant?.wp_url) return { synced: 0 };
  let page = 1;
  let total = 0;
  const cacheTable = getTableName("leads_cache");
  while (true) {
    const response = await axios.get(
      `${String(tenant.wp_url).replace(/\/$/, "")}/wp-json/alethe-crm/v1/leads`,
      {
        params: { page, limit: 200 },
        headers: { Authorization: `Bearer ${tenant.api_key}` },
        timeout: 30000,
      }
    );
    const leads = response.data?.leads || (Array.isArray(response.data) ? response.data : []);
    if (!Array.isArray(leads) || leads.length === 0) break;
    for (const lead of leads) {
      if (!lead.phone) continue;
      await pool.execute(
        `INSERT INTO \`${cacheTable}\`
          (client_id, phone, email, name, score, stage, utm_source, utm_medium, utm_campaign,
           cart_abandoned, total_orders, last_order_date, last_order_product, total_spent,
           days_since_last_purchase, visited_pages_json, qualification_json, last_synced_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
          email=VALUES(email), name=VALUES(name), score=VALUES(score), stage=VALUES(stage),
          utm_source=VALUES(utm_source), utm_medium=VALUES(utm_medium), utm_campaign=VALUES(utm_campaign),
          cart_abandoned=VALUES(cart_abandoned), total_orders=VALUES(total_orders),
          last_order_date=VALUES(last_order_date), last_order_product=VALUES(last_order_product),
          total_spent=VALUES(total_spent), days_since_last_purchase=VALUES(days_since_last_purchase),
          visited_pages_json=VALUES(visited_pages_json), qualification_json=VALUES(qualification_json),
          last_synced_at=VALUES(last_synced_at)`,
        [
          tenant.client_id, lead.phone, lead.email || null, lead.name || null,
          lead.score || 0, lead.stage || null, lead.utm_source || null,
          lead.utm_medium || null, lead.utm_campaign || null,
          lead.cart_abandoned ? 1 : 0, lead.total_orders || 0,
          lead.last_order_date || null, lead.last_order_product || null,
          lead.total_spent || 0, lead.days_since_last_purchase || null,
          lead.visited_pages ? JSON.stringify(lead.visited_pages) : null,
          lead.qualification ? JSON.stringify(lead.qualification) : null,
          nowMysql(),
        ]
      );
      total++;
    }
    if (leads.length < 200) break;
    page++;
  }
  return { synced: total };
}

// ── Campanha: Montar lista com filtros ─────────────────────────────────
async function buildCampaignList(campaignId) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  const campaignsTable = getTableName("campaigns");
  const cacheTable = getTableName("leads_cache");
  const recipientsTable = getTableName("campaign_recipients");
  const [campaigns] = await pool.execute(`SELECT * FROM \`${campaignsTable}\` WHERE id = ?`, [campaignId]);
  const campaign = campaigns[0];
  if (!campaign) throw new Error("Campaign not found");
  const filters = safeJsonParse(campaign.filter_params_json) || {};
  const conditions = [];
  const params = [];
  if (campaign.client_id) { conditions.push("client_id = ?"); params.push(campaign.client_id); }
  if (filters.inactive_days) { conditions.push("(last_order_date IS NULL OR last_order_date <= DATE_SUB(CURDATE(), INTERVAL ? DAY))"); params.push(Number(filters.inactive_days)); }
  if (filters.abandoned_cart_days) { conditions.push("cart_abandoned = 1"); conditions.push("(last_order_date IS NULL OR last_order_date <= DATE_SUB(CURDATE(), INTERVAL ? DAY))"); params.push(Number(filters.abandoned_cart_days)); }
  if (filters.viewed_product_slug) { conditions.push("visited_pages_json LIKE ?"); params.push(`%${filters.viewed_product_slug}%`); }
  if (filters.never_purchased) conditions.push("total_orders = 0");
  if (filters.score_min != null) { conditions.push("score >= ?"); params.push(Number(filters.score_min)); }
  if (filters.score_max != null) { conditions.push("score <= ?"); params.push(Number(filters.score_max)); }
  if (filters.stage) { conditions.push("stage = ?"); params.push(filters.stage); }
  if (filters.utm_source) { conditions.push("utm_source = ?"); params.push(filters.utm_source); }
  if (filters.min_orders) { conditions.push("total_orders >= ?"); params.push(Number(filters.min_orders)); }
  if (filters.min_spent != null) { conditions.push("total_spent >= ?"); params.push(Number(filters.min_spent)); }
  if (filters.max_spent != null) { conditions.push("total_spent <= ?"); params.push(Number(filters.max_spent)); }
  const where = conditions.length ? " WHERE " + conditions.join(" AND ") : "";
  const [leads] = await pool.execute(`SELECT * FROM \`${cacheTable}\`${where} ORDER BY score DESC LIMIT 10000`, params);
  await pool.execute(`DELETE FROM \`${recipientsTable}\` WHERE campaign_id = ? AND status = 'pending'`, [campaignId]);
  for (const lead of leads) {
    await pool.execute(
      `INSERT IGNORE INTO \`${recipientsTable}\` (campaign_id, client_id, phone, lead_name, status) VALUES (?, ?, ?, ?, 'pending')`,
      [campaignId, lead.client_id, lead.phone, lead.name || null]
    );
  }
  await pool.execute(`UPDATE \`${campaignsTable}\` SET total_in_list = ? WHERE id = ?`, [leads.length, campaignId]);
  return { total: leads.length };
}

// ── Campanha: Enviar lote ──────────────────────────────────────────────
async function sendCampaignBatch(campaignId, limit = 50) {
  const pool = await getDbPool();
  if (!pool) throw new Error("DB unavailable");
  const campaignsTable = getTableName("campaigns");
  const recipientsTable = getTableName("campaign_recipients");
  const [campaigns] = await pool.execute(`SELECT * FROM \`${campaignsTable}\` WHERE id = ?`, [campaignId]);
  const campaign = campaigns[0];
  if (!campaign) throw new Error("Campaign not found");
  const [recipients] = await pool.execute(
    `SELECT * FROM \`${recipientsTable}\` WHERE campaign_id = ? AND status = 'pending' LIMIT ?`,
    [campaignId, Number(limit)]
  );
  let sent = 0;
  let failed = 0;
  for (const recipient of recipients) {
    try {
      let payload;
      if (campaign.message_type === "template" && campaign.template_name) {
        payload = {
          messaging_product: "whatsapp", to: recipient.phone, type: "template",
          template: { name: campaign.template_name, language: { code: campaign.template_language || "pt_BR" } },
        };
      } else if (campaign.message_text) {
        payload = {
          messaging_product: "whatsapp", to: recipient.phone, type: "text",
          text: { body: campaign.message_text, preview_url: false },
        };
      } else { continue; }
      const recipientTenant = recipient.client_id ? await getTenantById(recipient.client_id) : null;
      const data = await waContext.run(waCredentialsForTenant(recipientTenant), () => sendWhatsAppRequest(payload));
      const messageId = data.messages?.[0]?.id || null;
      await pool.execute(
        `UPDATE \`${recipientsTable}\` SET status = 'sent', message_id = ?, sent_at = ? WHERE id = ?`,
        [messageId, nowMysql(), recipient.id]
      );
      if (messageId) {
        upsertTrackedMessage({ id: messageId, type: campaign.message_type === "template" ? "template" : "text",
          to: recipient.phone, templateName: campaign.template_name || null,
          acceptedAt: new Date().toISOString(), latestStatus: "accepted", apiAccepted: true });
      }
      // Registrar no histórico para aparecer na conversa do atendimento
      try {
        const cid = recipient.client_id || "automation";
        const logMsg = campaign.message_type === "template" && campaign.template_name
          ? `📨 [Campanha] Modelo enviado: ${campaign.template_name}`
          : `📨 [Campanha] ${campaign.message_text || ""}`;
        await saveConversationMessage(cid, recipient.phone, "human", logMsg, null);
      } catch (_) { /* não bloquear o envio se o log falhar */ }
      sent++;
    } catch (_err) {
      await pool.execute(`UPDATE \`${recipientsTable}\` SET status = 'failed', failed_at = ? WHERE id = ?`, [nowMysql(), recipient.id]);
      failed++;
    }
  }
  await refreshCampaignTotals(campaignId);
  const remaining = recipients.length - sent - failed;
  return { sent, failed, remaining };
}

async function refreshCampaignTotals(campaignId) {
  const pool = await getDbPool();
  if (!pool) return;
  const recipientsTable = getTableName("campaign_recipients");
  const campaignsTable = getTableName("campaigns");
  const [rows] = await pool.execute(
    `SELECT
       SUM(status IN ('sent','delivered','read')) AS total_sent,
       SUM(status = 'delivered') AS total_delivered,
       SUM(status = 'read') AS total_read,
       SUM(status = 'failed') AS total_failed
     FROM \`${recipientsTable}\` WHERE campaign_id = ?`,
    [campaignId]
  );
  const t = rows[0];
  await pool.execute(
    `UPDATE \`${campaignsTable}\` SET total_sent=?, total_delivered=?, total_read=?, total_failed=? WHERE id=?`,
    [t.total_sent || 0, t.total_delivered || 0, t.total_read || 0, t.total_failed || 0, campaignId]
  );
}

// ── Campanha: Atualizar status por webhook ─────────────────────────────
async function updateCampaignRecipientFromWebhook(messageId, status) {
  const pool = await getDbPool();
  if (!pool || !messageId) return;
  const recipientsTable = getTableName("campaign_recipients");
  const fieldMap = { delivered: "delivered_at", read: "read_at", failed: "failed_at" };
  const field = fieldMap[status];
  if (!field) return;
  const [updated] = await pool.execute(
    `UPDATE \`${recipientsTable}\` SET status = ?, ${field} = ? WHERE message_id = ? AND status != 'read'`,
    [status, nowMysql(), messageId]
  );
  if (updated.affectedRows === 0) return;
  const [rows] = await pool.execute(
    `SELECT DISTINCT campaign_id FROM \`${recipientsTable}\` WHERE message_id = ?`, [messageId]
  );
  for (const row of rows) await refreshCampaignTotals(row.campaign_id);
}

// =====================================================================
// FIM DA SEÇÃO MULTI-TENANT E CAMPANHAS
// =====================================================================

router.get("/health", async (_req, res) => {
  try {
    validateConfig();
    const metadata = await fetchPhoneNumberMetadata().catch(() => null);

    const payload = {
      ok: true,
      mode: "whatsapp-cloud-api",
      apiVersion,
      phoneNumberId,
      basePath: appBasePath,
      displayPhoneNumber: metadata?.display_phone_number || null,
      verifiedName: metadata?.verified_name || null,
      businessAccountId: businessAccountId || null,
      webhookVerifyTokenConfigured: Boolean(process.env.WHATSAPP_WEBHOOK_VERIFY_TOKEN),
      appSecretConfigured: Boolean(appSecret),
      mysqlQueueEnabled: isMySqlQueueEnabled(),
      mysqlConfigured: Boolean(mysqlHost && mysqlDatabase && mysqlUser),
      mysqlDriverInstalled: Boolean(mysql),
      wordpressAssistantConfigured: Boolean(wordpressAssistantUrl && wordpressAssistantToken),
    };

    addLog("health", "Consulta de health executada com sucesso.", payload);
    res.json(payload);
  } catch (error) {
    addLog("error", "Falha ao consultar health.", error.message);
    res.status(500).json({
      ok: false,
      error: error.message,
    });
  }
});

router.get("/webhook", (req, res) => {
  const mode = req.query["hub.mode"];
  const token = req.query["hub.verify_token"];
  const challenge = req.query["hub.challenge"];

  if (mode === "subscribe" && token === verifyToken) {
    addLog("webhook", "Webhook verificado pela Meta com sucesso.");
    return res.status(200).send(challenge);
  }

  addLog("error", "Falha na verificacao do webhook.", {
    mode,
    receivedToken: token ? "informado" : "ausente",
  });
  return res.status(403).json({
    success: false,
    error: "Falha na verificacao do webhook.",
  });
});

router.post("/webhook", async (req, res) => {
  // Uma request HTTP da Meta pertence a um unico App/numero — descobre qual
  // antes de validar a assinatura, pra usar o app secret do tenant certo
  // (cada loja pode estar num App separado na Meta, com secret proprio).
  const firstValue = req.body?.entry?.[0]?.changes?.[0]?.value || {};
  const incomingPhoneNumberId = firstValue.metadata?.phone_number_id || null;
  const tenant = await getTenantByWhatsAppNumber(incomingPhoneNumberId).catch(() => null);

  if (!verifyMetaSignature(req, tenant?.whatsapp_app_secret)) {
    addLog("error", "Assinatura do webhook invalida.");
    return res.status(401).json({
      success: false,
      error: "Assinatura do webhook invalida.",
    });
  }

  const { messages, statuses } = extractWebhookMessages(req.body);

  if (messages.length) {
    console.log("Mensagens recebidas da Meta:");
    console.log(JSON.stringify(messages, null, 2));
    addLog("incoming_message", "Mensagens recebidas da Meta.", messages);
  }

  if (statuses.length) {
    console.log("Status de envio/entrega:");
    console.log(JSON.stringify(statuses, null, 2));
    addLog("delivery_status", "Status de envio/entrega recebidos.", statuses);

    for (const status of statuses) {
      upsertTrackedMessage({
        id: status.id,
        latestStatus: status.status,
        recipientId: status.recipientId,
        conversationId: status.conversationId,
        pricingCategory: status.pricingCategory,
        pricingBillable: status.pricingBillable,
        lastWebhookAt: status.timestamp,
        errors: status.errors,
      });
      void updateCampaignRecipientFromWebhook(status.id, status.status);
    }
  }

  res.sendStatus(200);

  if (messages.length) {
    waContext.run(waCredentialsForTenant(tenant), () => {
      void handleIncomingMessages(messages);
    });
  }

  return;
});

router.post("/send-text", async (req, res) => {
  try {
    validateConfig();

    const { to, body, preview_url, tenantId } = req.body;
    if (!to || !body) {
      return res.status(400).json({
        success: false,
        error: "`to` e `body` sao obrigatorios.",
      });
    }

    const payload = {
      messaging_product: "whatsapp",
      to,
      type: "text",
      text: {
        body,
        preview_url: Boolean(preview_url),
      },
    };

    const resolvedCid = tenantId || (await getClientIdForPhone(to));
    const tenant = resolvedCid ? await getTenantById(resolvedCid) : null;
    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest(payload));
    const messageId = data.messages?.[0]?.id || null;
    const acceptedStatus = data.messages?.[0]?.message_status || "accepted";

    upsertTrackedMessage({
      id: messageId,
      type: "text",
      to,
      acceptedAt: new Date().toISOString(),
      latestStatus: acceptedStatus,
      apiAccepted: true,
      input: data.contacts?.[0]?.input || to,
      waId: data.contacts?.[0]?.wa_id || null,
    });

    addLog("send_text", `Mensagem de texto enviada para ${to}.`, data);
    return res.json({ success: true, data });
  } catch (error) {
    addLog("error", "Falha ao enviar mensagem de texto.", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

router.post("/send-template", async (req, res) => {
  try {
    validateConfig();

    const { to, templateName, languageCode = "pt_BR", bodyParameters = [], tenantId } = req.body;

    if (!to || !templateName) {
      return res.status(400).json({
        success: false,
        error: "`to` e `templateName` sao obrigatorios.",
      });
    }

    const components = [];

    if (Array.isArray(bodyParameters) && bodyParameters.length > 0) {
      components.push({
        type: "body",
        parameters: bodyParameters.map((text) => ({
          type: "text",
          text: String(text),
        })),
      });
    }

    const payload = {
      messaging_product: "whatsapp",
      to,
      type: "template",
      template: {
        name: templateName,
        language: {
          code: languageCode,
        },
        ...(components.length ? { components } : {}),
      },
    };

    const resolvedCid = tenantId || (await getClientIdForPhone(to));
    const tenant = resolvedCid ? await getTenantById(resolvedCid) : null;
    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest(payload));
    const messageId = data.messages?.[0]?.id || null;
    const acceptedStatus = data.messages?.[0]?.message_status || "accepted";

    upsertTrackedMessage({
      id: messageId,
      type: "template",
      to,
      templateName,
      acceptedAt: new Date().toISOString(),
      latestStatus: acceptedStatus,
      apiAccepted: true,
      input: data.contacts?.[0]?.input || to,
      waId: data.contacts?.[0]?.wa_id || null,
    });

    // Registrar no histórico para aparecer na conversa do atendimento
    try {
      const pool = await getDbPool();
      if (pool) {
        const cid = resolvedCid || "automation";
        await saveConversationMessage(cid, to, "human", `📨 [Automação] Modelo enviado: ${templateName}`, null);
      }
    } catch (_) { /* não bloquear o envio se o log falhar */ }

    addLog("send_template", `Template ${templateName} enviado para ${to}.`, data);
    return res.json({ success: true, data });
  } catch (error) {
    addLog("error", "Falha ao enviar template.", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

router.get("/message-templates", async (req, res) => {
  try {
    validateConfig();

    const tenant = req.query.tenantId ? await getTenantById(req.query.tenantId) : null;
    const wabaId = await waContext.run(waCredentialsForTenant(tenant), () => resolveBusinessAccountId(req.query.wabaId));
    if (!wabaId) {
      return res.status(400).json({
        success: false,
        error: "Nao foi possivel descobrir o `wabaId`. Informe na query ou configure `WHATSAPP_BUSINESS_ACCOUNT_ID` no .env.",
      });
    }

    const data = await waContext.run(waCredentialsForTenant(tenant), () => listMessageTemplates(wabaId));
    addLog("template_list", "Lista de templates consultada.", {
      wabaId,
      total: Array.isArray(data.data) ? data.data.length : 0,
    });
    return res.json({ success: true, data });
  } catch (error) {
    addLog("error", "Falha ao listar templates.", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

router.post("/submit-template", async (req, res) => {
  try {
    validateConfig();

    const {
      wabaId: requestWabaId,
      name,
      category,
      language = "pt_BR",
      bodyText,
      footerText,
      bodyExamples = [],
      headerFormat = "NONE",
      headerText = "",
      headerExampleHandle = "",
      allowCategoryChange = true,
      tenantId,
    } = req.body;

    const tenant = tenantId ? await getTenantById(tenantId) : null;
    const wabaId = await waContext.run(waCredentialsForTenant(tenant), () => resolveBusinessAccountId(requestWabaId));
    if (!wabaId) {
      return res.status(400).json({
        success: false,
        error: "Nao foi possivel descobrir o `wabaId`. Informe manualmente ou configure `WHATSAPP_BUSINESS_ACCOUNT_ID` no .env.",
      });
    }

    if (!name || !category || !bodyText) {
      return res.status(400).json({
        success: false,
        error: "`name`, `category` e `bodyText` sao obrigatorios.",
      });
    }

    const normalizedExamples = Array.isArray(bodyExamples)
      ? bodyExamples.map((item) => String(item).trim()).filter(Boolean)
      : [];

    const data = await waContext.run(waCredentialsForTenant(tenant), () => createMessageTemplate({
      wabaId,
      name,
      category,
      language,
      bodyText,
      footerText,
      bodyExamples: normalizedExamples,
      headerFormat,
      headerText,
      headerExampleHandle,
      allowCategoryChange,
    }));

    addLog("template_submission", `Template ${name} enviado para aprovacao.`, {
      wabaId,
      category,
      language,
      headerFormat,
      response: data,
    });

    return res.json({ success: true, data });
  } catch (error) {
    addLog("error", "Falha ao enviar template para aprovacao.", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

// Variante de /submit-template que aceita os `components` do template já
// montados pelo chamador (ex: suporta BUTTONS, que buildTemplateComponents
// nao monta) — usada pelo Pulse AI.
router.post("/api/templates/create", async (req, res) => {
  try {
    validateConfig();

    const { tenantId, wabaId: requestWabaId, name, category, language = "pt_BR", components, allowCategoryChange = true } = req.body || {};

    if (!name || !category || !Array.isArray(components) || !components.length) {
      return res.status(400).json({
        success: false,
        error: "`name`, `category` e `components` sao obrigatorios.",
      });
    }

    const tenant = tenantId ? await getTenantById(tenantId) : null;
    const wabaId = await waContext.run(waCredentialsForTenant(tenant), () => resolveBusinessAccountId(requestWabaId));
    if (!wabaId) {
      return res.status(400).json({
        success: false,
        error: "Nao foi possivel descobrir o `wabaId`. Informe manualmente, cadastre o tenant ou configure `WHATSAPP_BUSINESS_ACCOUNT_ID` no .env.",
      });
    }

    const data = await waContext.run(waCredentialsForTenant(tenant), () => createMessageTemplate({
      wabaId, name, category, language, components, allowCategoryChange,
    }));

    addLog("template_submission", `Template ${name} enviado para aprovacao (Pulse AI).`, { wabaId, category, language, response: data });
    return res.json({ success: true, ...data });
  } catch (error) {
    addLog("error", "Falha ao enviar template para aprovacao (Pulse AI).", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

// Lista templates da loja num formato enxuto {name,status,id,rejected_reason}
// — usada pelo cron/sync do Pulse AI pra atualizar o status local.
router.post("/api/templates/sync", async (req, res) => {
  try {
    validateConfig();

    const { tenantId, wabaId: requestWabaId } = req.body || {};
    const tenant = tenantId ? await getTenantById(tenantId) : null;
    const wabaId = await waContext.run(waCredentialsForTenant(tenant), () => resolveBusinessAccountId(requestWabaId));
    if (!wabaId) {
      return res.status(400).json({
        success: false,
        error: "Nao foi possivel descobrir o `wabaId`. Cadastre o tenant ou configure `WHATSAPP_BUSINESS_ACCOUNT_ID` no .env.",
      });
    }

    const data = await waContext.run(waCredentialsForTenant(tenant), () => listMessageTemplates(wabaId));
    const templates = (Array.isArray(data?.data) ? data.data : []).map((item) => ({
      id: item.id,
      name: item.name,
      status: item.status,
      rejected_reason: item.rejected_reason || null,
    }));

    return res.json({ success: true, templates });
  } catch (error) {
    addLog("error", "Falha ao sincronizar templates (Pulse AI).", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

// Recebe a URL de uma imagem ou vídeo já hospedada (ex: mídia da própria
// loja WordPress) e devolve o `handle` pronto pra usar como
// HEADER.example.header_handle na criação de um template com cabeçalho de
// imagem/vídeo — usado pelo Pulse AI quando o dono ou a IA anexam mídia
// específica a um template (não é usado pelos templates padrão, que
// continuam com cabeçalho de texto).
router.post("/api/templates/media/handle", async (req, res) => {
  try {
    validateConfig();
    const { tenantId, mediaUrl } = req.body || {};
    if (!mediaUrl) {
      return res.status(400).json({ success: false, error: "`mediaUrl` e obrigatorio." });
    }
    const tenant = tenantId ? await getTenantById(tenantId) : null;
    const creds = waCredentialsForTenant(tenant);
    if (!creds.appSecret) {
      return res.status(400).json({ success: false, error: "App Secret nao configurado para este tenant/instalacao (WHATSAPP_APP_SECRET)." });
    }
    const handle = await uploadTemplateHeaderMedia({ mediaUrl, accessToken: creds.accessToken, appSecret: creds.appSecret });
    addLog("template_media_upload", "Midia de header enviada pra Meta.", { mediaUrl });
    return res.json({ success: true, handle });
  } catch (error) {
    addLog("error", "Falha ao enviar midia de header de template.", error.response?.data || error.message);
    return res.status(error.response?.status || 500).json({
      success: false,
      error: error.response?.data || error.message,
    });
  }
});

router.post("/queue/template", async (req, res) => {
  try {
    validateConfig();

    if (!isMySqlQueueEnabled()) {
      return res.status(400).json({
        success: false,
        error: "Fila MySQL nao configurada no servidor.",
      });
    }

    const { templateRef, leadPayload, scheduledFor, eventName } = req.body || {};
    if (!templateRef?.name || !leadPayload?.phone || !scheduledFor || !eventName) {
      return res.status(400).json({
        success: false,
        error: "`templateRef.name`, `leadPayload.phone`, `scheduledFor` e `eventName` sao obrigatorios.",
      });
    }

    const job = await queueTemplateJob(req.body);
    addLog("queue_created", `Job ${job.id} adicionado na fila remota.`, {
      scheduledFor: job.scheduledFor,
      eventName,
      templateName: templateRef.name,
      leadId: req.body.leadId || 0,
    });
    return res.json({ success: true, job });
  } catch (error) {
    addLog("queue_error", "Falha ao criar job remoto.", error.message);
    return res.status(500).json({
      success: false,
      error: error.message,
    });
  }
});

router.post("/queue/process", async (req, res) => {
  try {
    validateConfig();
    const limit = Number(req.body?.limit || 20);
    const result = await processQueueJobs(limit);
    const stats = await fetchQueueStats();
    return res.json({ success: true, result, stats });
  } catch (error) {
    addLog("queue_error", "Falha ao processar fila sob demanda.", error.message);
    return res.status(500).json({
      success: false,
      error: error.message,
    });
  }
});

router.get("/queue/stats", async (_req, res) => {
  try {
    const stats = await fetchQueueStats();
    return res.json({ success: true, stats });
  } catch (error) {
    addLog("queue_error", "Falha ao consultar estatisticas da fila.", error.message);
    return res.status(500).json({
      success: false,
      error: error.message,
    });
  }
});

router.get("/message-tracker", async (req, res) => {
  try {
    const limit = Number(req.query.limit || 50);
    const messages = await fetchTrackedMessages(limit);
    res.json({
      success: true,
      messages,
    });
  } catch (error) {
    addLog("tracker_error", "Falha ao consultar message tracker.", error.message);
    res.status(500).json({
      success: false,
      error: error.message,
    });
  }
});

router.get("/logs", (_req, res) => {
  res.json({ success: true, logs });
});

// =====================================================================
// ROTAS: MULTI-TENANT, AGENTES, KNOWLEDGE, CAMPANHAS
// =====================================================================

// ── Tenants ────────────────────────────────────────────────────────────
router.get("/api/tenants", async (_req, res) => {
  try { res.json({ success: true, tenants: await getTenants() }); }
  catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/tenants", async (req, res) => {
  try {
    const {
      clientId, wpUrl, apiKey, active, companyName, companyDescription, siteUrl, catalogUrl, links,
      whatsappPhoneNumberId, whatsappAccessToken, whatsappAppSecret, whatsappBusinessAccountId,
      reengagementStages,
    } = req.body || {};
    if (!clientId || !wpUrl || !apiKey) return res.status(400).json({ success: false, error: "clientId, wpUrl e apiKey são obrigatórios." });
    await upsertTenant({
      clientId, wpUrl, apiKey, active, companyName, companyDescription, siteUrl, catalogUrl, links,
      whatsappPhoneNumberId, whatsappAccessToken, whatsappAppSecret, whatsappBusinessAccountId,
      reengagementStages,
    });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.delete("/api/tenants/:clientId", async (req, res) => {
  try { await deleteTenant(req.params.clientId); res.json({ success: true }); }
  catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Agentes ────────────────────────────────────────────────────────────
router.get("/api/agents", async (_req, res) => {
  try { res.json({ success: true, agents: await getAgents() }); }
  catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/agents", async (req, res) => {
  try {
    const { name } = req.body || {};
    if (!name) return res.status(400).json({ success: false, error: "name é obrigatório." });
    await upsertAgent(req.body);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.delete("/api/agents/:id", async (req, res) => {
  try { await deleteAgent(req.params.id); res.json({ success: true }); }
  catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Knowledge Base ─────────────────────────────────────────────────────
router.get("/api/knowledge", async (req, res) => {
  try {
    const agentId = req.query.agent_id ? Number(req.query.agent_id) : null;
    res.json({ success: true, items: await getKnowledgeItems(agentId) });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/knowledge", async (req, res) => {
  try {
    const { title, content } = req.body || {};
    if (!title || !content) return res.status(400).json({ success: false, error: "title e content são obrigatórios." });
    await upsertKnowledgeItem(req.body);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.delete("/api/knowledge/:id", async (req, res) => {
  try { await deleteKnowledgeItem(req.params.id); res.json({ success: true }); }
  catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Conversas ──────────────────────────────────────────────────────────
router.get("/api/conversations/:phone", async (req, res) => {
  try {
    const clientId = req.query.client_id || "";
    const limit = Number(req.query.limit || 20);
    const history = clientId
      ? await getConversationHistory(clientId, req.params.phone, limit)
      : [];
    res.json({ success: true, history });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.delete("/api/conversations/:phone", async (req, res) => {
  try {
    await clearConversationHistory(req.params.phone, req.query.client_id || null);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Sync de Leads do WordPress ─────────────────────────────────────────
router.post("/api/sync/leads/:clientId", async (req, res) => {
  try {
    const tenant = await getTenantById(req.params.clientId);
    if (!tenant) return res.status(404).json({ success: false, error: "Tenant não encontrado." });
    const result = await syncLeadsFromWordPress(tenant);
    addLog("leads_sync", `Sync de leads do tenant ${req.params.clientId} concluído.`, result);
    res.json({ success: true, ...result });
  } catch (e) {
    addLog("leads_sync_error", "Falha no sync de leads.", e.message);
    res.status(500).json({ success: false, error: e.message });
  }
});

router.get("/api/leads/:clientId", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const [rows] = await pool.execute(
      `SELECT * FROM \`${getTableName("leads_cache")}\` WHERE client_id = ? ORDER BY score DESC LIMIT 500`,
      [req.params.clientId]
    );
    res.json({ success: true, leads: rows, total: rows.length });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Campanhas ──────────────────────────────────────────────────────────
router.get("/api/campaigns", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const clientId = req.query.client_id;
    let rows;
    if (clientId) {
      [rows] = await pool.execute(
        `SELECT * FROM \`${getTableName("campaigns")}\` WHERE client_id = ? OR client_id IS NULL ORDER BY created_at DESC`,
        [clientId]
      );
    } else {
      [rows] = await pool.query(`SELECT * FROM \`${getTableName("campaigns")}\` ORDER BY created_at DESC`);
    }
    res.json({ success: true, campaigns: rows });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/campaigns", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const { name, clientId, description, filterParams, messageType, messageText, templateName, templateLanguage } = req.body || {};
    if (!name) return res.status(400).json({ success: false, error: "name é obrigatório." });
    const id = req.body.id;
    if (id) {
      await pool.execute(
        `UPDATE \`${getTableName("campaigns")}\` SET name=?, client_id=?, description=?, filter_params_json=?,
         message_type=?, message_text=?, template_name=?, template_language=? WHERE id=?`,
        [name, clientId || null, description || null,
          JSON.stringify(filterParams || {}), messageType || "text",
          messageText || null, templateName || null, templateLanguage || "pt_BR", id]
      );
    } else {
      const [result] = await pool.execute(
        `INSERT INTO \`${getTableName("campaigns")}\` (name, client_id, description, filter_params_json, message_type, message_text, template_name, template_language)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [name, clientId || null, description || null,
          JSON.stringify(filterParams || {}), messageType || "text",
          messageText || null, templateName || null, templateLanguage || "pt_BR"]
      );
      res.json({ success: true, id: result.insertId });
      return;
    }
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.get("/api/campaigns/:id", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const [rows] = await pool.execute(`SELECT * FROM \`${getTableName("campaigns")}\` WHERE id = ?`, [req.params.id]);
    if (!rows.length) return res.status(404).json({ success: false, error: "Campanha não encontrada." });
    res.json({ success: true, campaign: rows[0] });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.delete("/api/campaigns/:id", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    await pool.execute(`DELETE FROM \`${getTableName("campaign_recipients")}\` WHERE campaign_id = ?`, [req.params.id]);
    await pool.execute(`DELETE FROM \`${getTableName("campaigns")}\` WHERE id = ?`, [req.params.id]);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/campaigns/:id/preview", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const [campaigns] = await pool.execute(`SELECT * FROM \`${getTableName("campaigns")}\` WHERE id = ?`, [req.params.id]);
    const campaign = campaigns[0];
    if (!campaign) return res.status(404).json({ success: false, error: "Campanha não encontrada." });
    const filters = safeJsonParse(campaign.filter_params_json) || {};
    const conditions = [];
    const params = [];
    if (campaign.client_id) { conditions.push("client_id = ?"); params.push(campaign.client_id); }
    if (filters.inactive_days) { conditions.push("(last_order_date IS NULL OR last_order_date <= DATE_SUB(CURDATE(), INTERVAL ? DAY))"); params.push(Number(filters.inactive_days)); }
    if (filters.abandoned_cart_days) { conditions.push("cart_abandoned = 1"); }
    if (filters.viewed_product_slug) { conditions.push("visited_pages_json LIKE ?"); params.push(`%${filters.viewed_product_slug}%`); }
    if (filters.never_purchased) conditions.push("total_orders = 0");
    if (filters.score_min != null) { conditions.push("score >= ?"); params.push(Number(filters.score_min)); }
    if (filters.score_max != null) { conditions.push("score <= ?"); params.push(Number(filters.score_max)); }
    if (filters.stage) { conditions.push("stage = ?"); params.push(filters.stage); }
    if (filters.utm_source) { conditions.push("utm_source = ?"); params.push(filters.utm_source); }
    if (filters.min_orders) { conditions.push("total_orders >= ?"); params.push(Number(filters.min_orders)); }
    const where = conditions.length ? " WHERE " + conditions.join(" AND ") : "";
    const [rows] = await pool.execute(
      `SELECT phone, name, score, stage, total_orders, total_spent, last_order_date FROM \`${getTableName("leads_cache")}\`${where} ORDER BY score DESC LIMIT 50`,
      params
    );
    const [[{ total }]] = await pool.execute(`SELECT COUNT(*) AS total FROM \`${getTableName("leads_cache")}\`${where}`, params);
    res.json({ success: true, total, sample: rows });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/campaigns/:id/build-list", async (req, res) => {
  try {
    const result = await buildCampaignList(req.params.id);
    res.json({ success: true, ...result });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/campaigns/:id/send", async (req, res) => {
  try {
    validateConfig();
    const limit = Number(req.body?.limit || 50);
    const result = await sendCampaignBatch(req.params.id, limit);
    addLog("campaign_send", `Envio de campanha ${req.params.id} executado.`, result);
    res.json({ success: true, ...result });
  } catch (e) {
    addLog("campaign_error", "Falha ao enviar campanha.", e.message);
    res.status(500).json({ success: false, error: e.message });
  }
});

router.get("/api/campaigns/:id/results", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB unavailable" });
    const [campaign] = await pool.execute(`SELECT * FROM \`${getTableName("campaigns")}\` WHERE id = ?`, [req.params.id]);
    if (!campaign.length) return res.status(404).json({ success: false, error: "Campanha não encontrada." });
    const limit = Number(req.query.limit || 100);
    const [recipients] = await pool.execute(
      `SELECT id, phone, lead_name, status, message_id, sent_at, delivered_at, read_at, failed_at, skip_reason
       FROM \`${getTableName("campaign_recipients")}\`
       WHERE campaign_id = ? ORDER BY created_at DESC LIMIT ?`,
      [req.params.id, limit]
    );
    res.json({
      success: true,
      campaign: campaign[0],
      recipients,
      stats: {
        total_in_list: campaign[0].total_in_list,
        total_sent: campaign[0].total_sent,
        total_delivered: campaign[0].total_delivered,
        total_read: campaign[0].total_read,
        total_failed: campaign[0].total_failed,
        pending: campaign[0].total_in_list - campaign[0].total_sent - campaign[0].total_failed,
      },
    });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// ── Atendimento humano: listar conversas recentes ─────────────────────
router.get("/api/conversations-recent", async (req, res) => {
  try {
    const clientId    = req.query.client_id || null;
    const limit       = Number(req.query.limit || 50);
    const attendantId = req.query.attendant_id ? Number(req.query.attendant_id) : null;
    const isManager   = req.query.is_manager === "1";
    const rows        = await getRecentConversations(clientId, limit, { attendantId, isManager });
    res.json({ success: true, conversations: rows });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Listar quem está em atendimento humano
router.get("/api/attendance", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.json({ success: true, attending: [] });
    const [rows] = await pool.query(`SELECT * FROM \`${getTableName("human_attendance")}\` ORDER BY last_activity DESC`);
    res.json({ success: true, attending: rows });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Assumir atendimento de um número
router.post("/api/attendance/take", async (req, res) => {
  try {
    const { phone, clientId, attendantName, attendantId } = req.body || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    await takeHumanAttendance(phone, clientId, attendantName);
    await setAssignment(phone, clientId, attendantId, attendantName, attendantId, attendantName);
    addLog("attendance_take", `Atendimento humano assumido para ${phone}.`, { attendantName });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Liberar número de volta para a IA
router.post("/api/attendance/release", async (req, res) => {
  try {
    const { phone } = req.body || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    await releaseHumanAttendance(phone);
    addLog("attendance_release", `Conversa ${phone} liberada de volta para a IA.`);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Ver atribuição de uma conversa
router.get("/api/attendance/assignment", async (req, res) => {
  try {
    const { phone } = req.query || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    const assignment = await getAssignment(phone);
    res.json({ success: true, assignment });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Transferir/atribuir conversa a um atendente
router.post("/api/attendance/assign", async (req, res) => {
  try {
    const { phone, clientId, targetAttendantId, targetAttendantName, assignedById, assignedByName, isManager } = req.body || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });

    if (!isManager) {
      const current = await getAssignment(phone);
      if (current && current.attendant_id && Number(current.attendant_id) !== Number(assignedById)) {
        return res.status(403).json({ success: false, error: "Você só pode transferir conversas atribuídas a você." });
      }
    }

    await setAssignment(phone, clientId, targetAttendantId || null, targetAttendantName || null, assignedById, assignedByName);
    addLog("attendance_assign", `Conversa ${phone} atribuída a ${targetAttendantName || "ninguém"}.`, { assignedByName });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Tags de conversa
router.get("/api/attendance/tags", async (req, res) => {
  try {
    const { phone } = req.query || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    const tags = await getConversationTags(phone);
    res.json({ success: true, tags });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/attendance/tags", async (req, res) => {
  try {
    const { phone, clientId, tag, color, attendantId, attendantName } = req.body || {};
    if (!phone || !tag) return res.status(400).json({ success: false, error: "phone e tag obrigatórios" });
    await addConversationTag(phone, clientId, tag, color, attendantId, attendantName);
    addLog("attendance_tag_add", `Tag "${tag}" adicionada à conversa ${phone}.`, { attendantName });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/attendance/tags/remove", async (req, res) => {
  try {
    const { phone, tag } = req.body || {};
    if (!phone || !tag) return res.status(400).json({ success: false, error: "phone e tag obrigatórios" });
    await removeConversationTag(phone, tag);
    addLog("attendance_tag_remove", `Tag "${tag}" removida da conversa ${phone}.`);
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Comentários/notas internas de conversa
router.get("/api/attendance/comments", async (req, res) => {
  try {
    const { phone } = req.query || {};
    const limit = Number(req.query.limit || 50);
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    const comments = await getConversationComments(phone, limit);
    res.json({ success: true, comments });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/attendance/comments", async (req, res) => {
  try {
    const { phone, clientId, comment, attendantId, attendantName } = req.body || {};
    if (!phone || !comment) return res.status(400).json({ success: false, error: "phone e comment obrigatórios" });
    await addConversationComment(phone, clientId, comment, attendantId, attendantName);
    addLog("attendance_comment", `Nova nota interna na conversa ${phone}.`, { attendantName });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Foto manual da conversa (avatar)
router.get("/api/attendance/photo", async (req, res) => {
  try {
    const { phone } = req.query || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    const photo_url = await getConversationPhoto(phone);
    res.json({ success: true, photo_url });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

router.post("/api/attendance/photo", async (req, res) => {
  try {
    const { phone, photoUrl, attendantId, attendantName } = req.body || {};
    if (!phone) return res.status(400).json({ success: false, error: "phone obrigatório" });
    if (photoUrl && !/^https?:\/\//i.test(photoUrl)) {
      return res.status(400).json({ success: false, error: "URL de foto inválida (use http:// ou https://)." });
    }
    await setConversationPhoto(phone, photoUrl || null, attendantId, attendantName);
    addLog("attendance_photo", `Foto da conversa ${phone} atualizada.`, { attendantName });
    res.json({ success: true });
  } catch (e) { res.status(500).json({ success: false, error: e.message }); }
});

// Enviar mensagem de texto como atendente humano
router.post("/api/attendance/send-text", async (req, res) => {
  try {
    validateConfig();
    const { phone, text, tenantId } = req.body || {};
    if (!phone || !text) return res.status(400).json({ success: false, error: "phone e text obrigatórios" });
    const resolvedCid = tenantId || (await getClientIdForPhone(phone));
    const tenant = resolvedCid ? await getTenantById(resolvedCid) : null;
    const cid = resolvedCid || "manual";
    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
      messaging_product: "whatsapp", to: phone, type: "text",
      text: { body: text, preview_url: false },
    }));
    const messageId = data.messages?.[0]?.id || null;
    // Salvar no histórico como "human"
    const pool = await getDbPool();
    if (pool) {
      await pool.execute(
        `INSERT INTO \`${getTableName("conversations")}\` (client_id, phone, role, message, created_at) VALUES (?, ?, 'human', ?, ?)`,
        [cid, phone, text, nowMysql()]
      );
      await pool.execute(
        `UPDATE \`${getTableName("human_attendance")}\` SET last_activity = NOW() WHERE phone = ?`, [phone]
      );
    }
    res.json({ success: true, messageId });
  } catch (e) {
    res.status(500).json({ success: false, error: e.response?.data || e.message });
  }
});

// Enviar imagem/vídeo por URL
router.post("/api/attendance/send-media", async (req, res) => {
  try {
    validateConfig();
    const { phone, mediaUrl, mediaType = "image", caption = "", filename = "", tenantId } = req.body || {};
    if (!phone || !mediaUrl) return res.status(400).json({ success: false, error: "phone e mediaUrl obrigatórios" });
    const typeMap = { image: "image", video: "video", audio: "audio", document: "document" };
    const waType = typeMap[mediaType] || "image";
    const mediaObj = { link: mediaUrl };
    if (caption && waType !== "audio") mediaObj.caption = caption;

    const resolvedCid = tenantId || (await getClientIdForPhone(phone));
    const tenant = resolvedCid ? await getTenantById(resolvedCid) : null;
    const cid = resolvedCid || "manual";

    let messageId = null;
    let fallback = null;
    try {
      const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
        messaging_product: "whatsapp", to: phone, type: waType,
        [waType]: mediaObj,
      }));
      messageId = data.messages?.[0]?.id || null;
    } catch (e) {
      // Áudio gravado pelo navegador pode vir em formato não aceito pela Meta como
      // "audio" (ex: audio/webm). Tenta reenviar como documento para não perder a mensagem.
      if (waType === "audio") {
        const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
          messaging_product: "whatsapp", to: phone, type: "document",
          document: { link: mediaUrl },
        }));
        messageId = data.messages?.[0]?.id || null;
        fallback = "document";
      } else {
        throw e;
      }
    }

    // Salvar no histórico como "human", com marcador de mídia
    const pool = await getDbPool();
    if (pool) {
      const marker = JSON.stringify({
        kind: "media",
        mediaType,
        url: mediaUrl,
        caption: caption || "",
        filename: filename || "",
      });
      await pool.execute(
        `INSERT INTO \`${getTableName("conversations")}\` (client_id, phone, role, message, created_at) VALUES (?, ?, 'human', ?, ?)`,
        [cid, phone, marker, nowMysql()]
      );
      await pool.execute(
        `UPDATE \`${getTableName("human_attendance")}\` SET last_activity = NOW() WHERE phone = ?`, [phone]
      );
    }

    res.json({ success: true, messageId, fallback });
  } catch (e) {
    res.status(500).json({ success: false, error: e.response?.data || e.message });
  }
});

// Servir mídia recebida do WhatsApp (proxy do Meta Graph API)
router.get("/api/attendance/media/:mediaId", async (req, res) => {
  try {
    const { mediaId } = req.params;
    if (!mediaId) return res.status(400).json({ success: false, error: "mediaId obrigatório" });
    const tenantId = req.query.tenantId || req.query.clientId || null;
    const tenant = tenantId ? await getTenantById(tenantId) : null;
    const { mimeType, base64 } = await waContext.run(waCredentialsForTenant(tenant), () => {
      validateConfig();
      return downloadWhatsAppMedia(mediaId);
    });
    const buffer = Buffer.from(base64, "base64");
    res.set("Content-Type", mimeType || "application/octet-stream");
    res.set("Cache-Control", "private, max-age=3600");
    res.send(buffer);
  } catch (e) {
    res.status(500).json({ success: false, error: e.response?.data || e.message });
  }
});

// Enviar modelo (template) aprovado — usado para reabrir conversa após a janela de 24h
// Preenche retroativamente o nome (via CRM do WordPress) de conversas já existentes
// que ainda não têm lead_name em phone_tenant_map. Uso único/manual via curl.
router.post("/api/attendance/backfill-names", async (req, res) => {
  try {
    const pool = await getDbPool();
    if (!pool) return res.status(503).json({ success: false, error: "DB indisponível" });
    const clientId = req.body?.clientId || req.query.clientId || null;

    const params = [];
    let sql = `
      SELECT DISTINCT c.client_id, c.phone
      FROM \`${getTableName("conversations")}\` c
      LEFT JOIN \`${getTableName("phone_tenant_map")}\` m ON m.phone = c.phone
      WHERE (m.lead_name IS NULL OR m.lead_name = '') AND c.client_id IS NOT NULL AND c.client_id <> 'manual'`;
    if (clientId) { sql += " AND c.client_id = ?"; params.push(clientId); }
    sql += " LIMIT 500";

    const [rows] = await pool.execute(sql, params);
    let updated = 0;
    for (const row of rows) {
      await backfillLeadName(row.client_id, row.phone);
      const [after] = await pool.execute(
        `SELECT lead_name FROM \`${getTableName("phone_tenant_map")}\` WHERE phone = ?`, [row.phone]
      );
      if (after[0]?.lead_name) updated++;
    }
    res.json({ success: true, checked: rows.length, updated });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message });
  }
});

router.post("/api/attendance/send-template", async (req, res) => {
  try {
    validateConfig();
    const { phone, templateName, languageCode = "pt_BR", bodyParameters = [], tenantId } = req.body || {};
    if (!phone || !templateName) return res.status(400).json({ success: false, error: "phone e templateName obrigatórios" });

    const components = [];
    if (Array.isArray(bodyParameters) && bodyParameters.length > 0) {
      components.push({
        type: "body",
        parameters: bodyParameters.map((text) => ({ type: "text", text: String(text) })),
      });
    }

    const resolvedCid = tenantId || (await getClientIdForPhone(phone));
    const tenant = resolvedCid ? await getTenantById(resolvedCid) : null;
    const cid = resolvedCid || "manual";

    const data = await waContext.run(waCredentialsForTenant(tenant), () => sendWhatsAppRequest({
      messaging_product: "whatsapp", to: phone, type: "template",
      template: { name: templateName, language: { code: languageCode }, ...(components.length ? { components } : {}) },
    }));
    const messageId = data.messages?.[0]?.id || null;

    const pool = await getDbPool();
    if (pool) {
      await pool.execute(
        `INSERT INTO \`${getTableName("conversations")}\` (client_id, phone, role, message, created_at) VALUES (?, ?, 'human', ?, ?)`,
        [cid, phone, `📨 Modelo enviado: ${templateName}`, nowMysql()]
      );
      await pool.execute(
        `UPDATE \`${getTableName("human_attendance")}\` SET last_activity = NOW() WHERE phone = ?`, [phone]
      );
    }

    addLog("send_template", `Template ${templateName} enviado para ${phone} (atendimento).`, data);
    res.json({ success: true, messageId });
  } catch (e) {
    addLog("error", "Falha ao enviar template (atendimento).", e.response?.data || e.message);
    res.status(e.response?.status || 500).json({ success: false, error: e.response?.data || e.message });
  }
});

// Diagnóstico: tudo sobre um número de telefone ─────────────────────
router.get("/api/debug/phone/:phone", async (req, res) => {
  const phone = String(req.params.phone).replace(/\D/g, "");
  const result = { phone, checkedAt: new Date().toISOString() };
  try {
    const pool = await getDbPool();
    if (pool) {
      // 1. Mapeamento phone → tenant
      const [mapped] = await pool.execute(
        `SELECT * FROM \`${getTableName("phone_tenant_map")}\` WHERE phone = ?`, [phone]
      );
      result.phoneTenantMap = mapped;

      // 2. Lead no cache local
      const phoneSuffix = phone.slice(-9);
      const [cached] = await pool.execute(
        `SELECT client_id, phone, name, email, score, stage, total_orders, last_order_date, cart_abandoned, last_synced_at
         FROM \`${getTableName("leads_cache")}\` WHERE phone LIKE ?`,
        [`%${phoneSuffix}`]
      );
      result.leadsCache = cached;

      // 3. Últimas conversas
      const [convs] = await pool.execute(
        `SELECT role, LEFT(message,120) AS message_preview, agent_id, created_at
         FROM \`${getTableName("conversations")}\` WHERE phone = ?
         ORDER BY created_at DESC LIMIT 10`,
        [phone]
      );
      result.recentConversations = convs;
      result.conversationCount = convs.length;
    }

    // 4. Resolver tenant em tempo real
    const tenant = await resolveTenantForPhone(phone).catch((e) => ({ error: e.message }));
    result.resolvedTenant = tenant
      ? { client_id: tenant.client_id, wp_url: tenant.wp_url, active: tenant.active }
      : null;

    // 5. Se encontrou tenant, puxa contexto do lead no WordPress
    if (tenant && tenant.wp_url) {
      const ctx = await fetchLeadContextFromWP(tenant, phone).catch((e) => ({ error: e.message }));
      result.leadContextFromWP = ctx;
    }

    // 6. Agentes disponíveis para o tenant
    if (tenant) {
      const allAgents = await getAgents();
      const agent = resolveAgentForTenant(tenant.client_id, allAgents, "");
      result.resolvedAgent = agent
        ? { id: agent.id, name: agent.name, assignedDomains: safeJsonParse(agent.assigned_domains_json) }
        : null;
    }

    res.json({ success: true, ...result });
  } catch (e) {
    res.status(500).json({ success: false, error: e.message, ...result });
  }
});

// =====================================================================
// FIM DAS ROTAS MULTI-TENANT E CAMPANHAS
// =====================================================================

app.use(appBasePath, router);

app.listen(port, async () => {
  try {
    validateConfig();
    if (isMySqlQueueEnabled()) {
      await ensurePersistenceTables();
      startQueueWorker();
      startReengagementWorker();
    }

    console.log(`Servidor oficial do WhatsApp Cloud API em ${buildLocalUrl("/")}`);
    console.log(`Webhook de verificacao em ${buildLocalUrl("/webhook")}`);
    console.log(`Painel de testes em ${buildLocalUrl("/")}`);
    if (isMySqlQueueEnabled()) {
      console.log(`Fila MySQL ativa em ${mysqlHost}:${mysqlPort}/${mysqlDatabase}`);
    } else {
      console.log("Fila MySQL desativada: variaveis de banco ou mysql2 ausentes.");
    }
    addLog("startup", `Servidor iniciado na porta ${port}.`, {
      apiVersion,
      phoneNumberId,
      basePath: appBasePath,
      mysqlQueueEnabled: isMySqlQueueEnabled(),
      mysqlConfigured: Boolean(mysqlHost && mysqlDatabase && mysqlUser),
      mysqlDriverInstalled: Boolean(mysql),
    });
  } catch (error) {
    console.error("Falha ao iniciar servidor oficial:", error.message);
    addLog("error", "Falha ao iniciar servidor oficial.", error.message);
  }
});
