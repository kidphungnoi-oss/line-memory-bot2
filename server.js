require("dotenv").config();

const express = require("express");
const crypto = require("crypto");
const { Pool } = require("pg");

const app = express();
const PORT = process.env.PORT || 3000;

const CHANNEL_SECRET = process.env.LINE_CHANNEL_SECRET;
const CHANNEL_ACCESS_TOKEN = process.env.LINE_CHANNEL_ACCESS_TOKEN;
const DATABASE_URL = process.env.DATABASE_URL;

if (!CHANNEL_SECRET) {
  console.error("Missing LINE_CHANNEL_SECRET");
  process.exit(1);
}

if (!CHANNEL_ACCESS_TOKEN) {
  console.error("Missing LINE_CHANNEL_ACCESS_TOKEN");
  process.exit(1);
}

if (!DATABASE_URL) {
  console.error("Missing DATABASE_URL");
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false }
});

// สำคัญ: ต้องใช้ raw body เพื่อเอา body เดิมไป verify signature
app.use(
  express.raw({
    type: "*/*",
    limit: "2mb"
  })
);

function verifyLineSignature(rawBodyBuffer, signature) {
  if (!signature) return false;

  const body = rawBodyBuffer.toString("utf8");
  const hash = crypto
    .createHmac("SHA256", CHANNEL_SECRET)
    .update(body)
    .digest("base64");

  try {
    return crypto.timingSafeEqual(
      Buffer.from(hash),
      Buffer.from(signature)
    );
  } catch {
    return false;
  }
}

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS line_messages (
      id SERIAL PRIMARY KEY,
      webhook_event_id TEXT UNIQUE,
      message_id TEXT,
      reply_token TEXT,
      group_id TEXT,
      room_id TEXT,
      user_id TEXT,
      chat_type TEXT,
      message_type TEXT,
      text TEXT,
      timestamp_ms BIGINT,
      created_at TIMESTAMP DEFAULT NOW()
    );
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_line_messages_group_id
    ON line_messages(group_id);
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_line_messages_room_id
    ON line_messages(room_id);
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_line_messages_user_id
    ON line_messages(user_id);
  `);

  await pool.query(`
    CREATE INDEX IF NOT EXISTS idx_line_messages_timestamp_ms
    ON line_messages(timestamp_ms DESC);
  `);

  console.log("Database ready");
}

function getChatKey(source = {}) {
  if (source.type === "group" && source.groupId) {
    return { keyType: "group", keyValue: source.groupId };
  }
  if (source.type === "room" && source.roomId) {
    return { keyType: "room", keyValue: source.roomId };
  }
  if (source.type === "user" && source.userId) {
    return { keyType: "user", keyValue: source.userId };
  }
  return { keyType: "unknown", keyValue: null };
}

async function saveTextMessage(event) {
  if (event.type !== "message") return;
  if (!event.message || event.message.type !== "text") return;

  const source = event.source || {};
  const message = event.message || {};

  await pool.query(
    `
    INSERT INTO line_messages (
      webhook_event_id,
      message_id,
      reply_token,
      group_id,
      room_id,
      user_id,
      chat_type,
      message_type,
      text,
      timestamp_ms
    )
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (webhook_event_id) DO NOTHING
    `,
    [
      event.webhookEventId || null,
      message.id || null,
      event.replyToken || null,
      source.groupId || null,
      source.roomId || null,
      source.userId || null,
      source.type || null,
      message.type || null,
      message.text || "",
      event.timestamp || null
    ]
  );
}

async function queryLatestMessages(chat, limit = 10) {
  if (!chat.keyValue) return [];

  let sql = "";
  if (chat.keyType === "group") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE group_id = $1
      ORDER BY timestamp_ms DESC
      LIMIT $2
    `;
  } else if (chat.keyType === "room") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE room_id = $1
      ORDER BY timestamp_ms DESC
      LIMIT $2
    `;
  } else if (chat.keyType === "user") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE user_id = $1
      ORDER BY timestamp_ms DESC
      LIMIT $2
    `;
  } else {
    return [];
  }

  const result = await pool.query(sql, [chat.keyValue, limit]);
  return result.rows;
}

async function searchMessages(chat, keyword, limit = 10) {
  if (!chat.keyValue || !keyword) return [];

  let sql = "";
  if (chat.keyType === "group") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE group_id = $1
        AND text ILIKE $2
      ORDER BY timestamp_ms DESC
      LIMIT $3
    `;
  } else if (chat.keyType === "room") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE room_id = $1
        AND text ILIKE $2
      ORDER BY timestamp_ms DESC
      LIMIT $3
    `;
  } else if (chat.keyType === "user") {
    sql = `
      SELECT user_id, text, timestamp_ms
      FROM line_messages
      WHERE user_id = $1
        AND text ILIKE $2
      ORDER BY timestamp_ms DESC
      LIMIT $3
    `;
  } else {
    return [];
  }

  const result = await pool.query(sql, [chat.keyValue, `%${keyword}%`, limit]);
  return result.rows;
}

async function countMessagesToday(chat) {
  if (!chat.keyValue) return 0;

  let whereClause = "";
  if (chat.keyType === "group") {
    whereClause = "group_id = $1";
  } else if (chat.keyType === "room") {
    whereClause = "room_id = $1";
  } else if (chat.keyType === "user") {
    whereClause = "user_id = $1";
  } else {
    return 0;
  }

  const now = new Date();
  const start = new Date(now);
  start.setHours(0, 0, 0, 0);

  const result = await pool.query(
    `
    SELECT COUNT(*)::int AS total
    FROM line_messages
    WHERE ${whereClause}
      AND timestamp_ms >= $2
    `,
    [chat.keyValue, start.getTime()]
  );

  return result.rows[0]?.total || 0;
}

function formatDateTime(ms) {
  if (!ms) return "-";
  const d = new Date(Number(ms));
  return d.toLocaleString("th-TH", { hour12: false });
}

function truncateText(text, max = 120) {
  if (!text) return "";
  return text.length > max ? text.slice(0, max) + "..." : text;
}

async function replyMessage(replyToken, text) {
  if (!replyToken || !text) return;

  await fetch("https://api.line.me/v2/bot/message/reply", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Authorization": `Bearer ${CHANNEL_ACCESS_TOKEN}`
    },
    body: JSON.stringify({
      replyToken,
      messages: [
        {
          type: "text",
          text: text.slice(0, 5000)
        }
      ]
    })
  });
}

async function handleCommand(event) {
  if (event.type !== "message") return;
  if (!event.message || event.message.type !== "text") return;

  const text = (event.message.text || "").trim();
  if (!text.startsWith("!")) return;

  const chat = getChatKey(event.source || {});
  const replyToken = event.replyToken;

  if (text === "!ช่วยเหลือ" || text === "!help") {
    const helpText = [
      "คำสั่งที่ใช้ได้:",
      "!ล่าสุด",
      "!ล่าสุด 5",
      "!ค้นหา ปูน",
      "!นับวันนี้",
      "!ช่วยเหลือ"
    ].join("\n");
    await replyMessage(replyToken, helpText);
    return;
  }

  if (text.startsWith("!ล่าสุด")) {
    const parts = text.split(/\s+/);
    let limit = Number(parts[1] || 5);
    if (!Number.isFinite(limit) || limit <= 0) limit = 5;
    if (limit > 20) limit = 20;

    const rows = await queryLatestMessages(chat, limit);

    if (!rows.length) {
      await replyMessage(replyToken, "ยังไม่มีข้อความที่บันทึกไว้");
      return;
    }

    const lines = rows.map((row, i) => {
      return `${i + 1}) [${formatDateTime(row.timestamp_ms)}]\n${truncateText(row.text, 100)}`;
    });

    await replyMessage(replyToken, `ข้อความล่าสุด ${rows.length} รายการ\n\n${lines.join("\n\n")}`);
    return;
  }

  if (text.startsWith("!ค้นหา ")) {
    const keyword = text.replace(/^!ค้นหา\s+/, "").trim();

    if (!keyword) {
      await replyMessage(replyToken, "กรุณาใส่คำค้น เช่น !ค้นหา ปูน");
      return;
    }

    const rows = await searchMessages(chat, keyword, 10);

    if (!rows.length) {
      await replyMessage(replyToken, `ไม่พบข้อความที่มีคำว่า "${keyword}"`);
      return;
    }

    const lines = rows.map((row, i) => {
      return `${i + 1}) [${formatDateTime(row.timestamp_ms)}]\n${truncateText(row.text, 100)}`;
    });

    await replyMessage(replyToken, `ผลค้นหา "${keyword}" ${rows.length} รายการ\n\n${lines.join("\n\n")}`);
    return;
  }

  if (text === "!นับวันนี้") {
    const total = await countMessagesToday(chat);
    await replyMessage(replyToken, `วันนี้มีข้อความที่บันทึกไว้ ${total} ข้อความ`);
    return;
  }
}

app.get("/", async (req, res) => {
  res.status(200).send("LINE memory bot is running");
});

app.get("/health", async (req, res) => {
  try {
    await pool.query("SELECT 1");
    res.status(200).json({ ok: true });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post("/webhook", async (req, res) => {
  const signature = req.headers["x-line-signature"];
  const rawBody = req.body;

  if (!verifyLineSignature(rawBody, signature)) {
    return res.status(401).send("Invalid signature");
  }

  let body;
  try {
    body = JSON.parse(rawBody.toString("utf8"));
  } catch (err) {
    return res.status(400).send("Invalid JSON");
  }

  const events = body.events || [];

  // ตอบ 200 ให้ LINE ก่อน
  res.status(200).send("OK");

  // แล้วค่อยทำงานต่อ
  for (const event of events) {
    try {
      await saveTextMessage(event);
      await handleCommand(event);
    } catch (err) {
      console.error("Event handling error:", err);
    }
  }
});

initDb()
  .then(() => {
    app.listen(PORT, () => {
      console.log(`Server started on port ${PORT}`);
    });
  })
  .catch((err) => {
    console.error("Startup error:", err);
    process.exit(1);
  });