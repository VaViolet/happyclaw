/**
 * QQ OneBot v11 Connection Factory
 *
 * Implements QQ messaging via the OneBot v11 WebSocket protocol,
 * connecting to NapCat / go-cqhttp / Lagrange etc.
 *
 * Ported and adapted from openclaw_qq for HappyClaw's architecture.
 *
 * - WebSocket connection with auto-reconnect + exponential backoff
 * - Bearer token auth
 * - Heartbeat health check (45s interval, 180s stale timeout)
 * - Message segment parsing (text, image, at, reply, file, forward, record, video)
 * - Image download + vision base64
 * - Message deduplication (LRU 1000 / 30min TTL)
 * - Private + group chat support
 */
import crypto from 'crypto';
import http from 'node:http';
import https from 'node:https';
import WebSocket from 'ws';
import { storeChatMetadata, storeMessageDirect, updateChatName } from './db.js';
import { notifyNewImMessage } from './message-notifier.js';
import { broadcastNewMessage } from './web.js';
import { logger } from './logger.js';
import { saveDownloadedFile, MAX_FILE_SIZE } from './im-downloader.js';
import { detectImageMimeTypeStrict } from './image-detector.js';
import { markdownToPlainText, splitTextChunks } from './im-utils.js';

// ─── OneBot Types ─────────────────────────────────────────────

export type OneBotMessageSegment =
  | { type: 'text'; data: { text: string } }
  | { type: 'image'; data: { file: string; url?: string } }
  | { type: 'record'; data: { file: string; text?: string } }
  | { type: 'video'; data: { file: string } }
  | {
      type: 'file';
      data: {
        file?: string;
        name?: string;
        url?: string;
        file_id?: string;
        busid?: number | string;
        file_size?: number;
      };
    }
  | { type: 'json'; data?: Record<string, unknown> }
  | { type: 'forward'; data: { id: string } }
  | { type: 'at'; data: { qq: string } }
  | { type: 'reply'; data: { id: string } };

export type OneBotMessage = OneBotMessageSegment[];

export type OneBotEvent = {
  time: number;
  self_id: number;
  post_type: string;
  meta_event_type?: string;
  notice_type?: string;
  sub_type?: string;
  message_type?: 'private' | 'group' | 'guild';
  message_id?: number;
  user_id?: number;
  group_id?: number;
  guild_id?: string;
  channel_id?: string;
  target_id?: number;
  message?: OneBotMessage | string;
  raw_message?: string;
  sender?: {
    user_id: number;
    nickname: string;
    card?: string;
    role?: string;
  };
};

// ─── Constants ──────────────────────────────────────────────────

const MSG_DEDUP_MAX = 1000;
const MSG_DEDUP_TTL = 30 * 60 * 1000; // 30min
const MSG_SPLIT_LIMIT = 4000;
const HEARTBEAT_INTERVAL_MS = 45_000;
const HEARTBEAT_STALE_MS = 180_000;
const MAX_RECONNECT_DELAY_MS = 60_000;
const REJECT_COOLDOWN_MS = 5 * 60 * 1000;

const IMAGE_EXT_MAP: Record<string, string> = {
  'image/jpeg': '.jpg',
  'image/png': '.png',
  'image/gif': '.gif',
  'image/webp': '.webp',
};

// ─── Config & Types ─────────────────────────────────────────────

export interface QQOneBotConnectionConfig {
  wsUrl: string;
  accessToken?: string;
}

export interface QQOneBotConnectOpts {
  onReady?: () => void;
  onNewChat: (jid: string, name: string) => void;
  isChatAuthorized: (jid: string) => boolean;
  ignoreMessagesBefore?: number;
  onPairAttempt?: (
    jid: string,
    chatName: string,
    code: string,
  ) => Promise<boolean>;
  onCommand?: (chatJid: string, command: string) => Promise<string | null>;
  resolveGroupFolder?: (jid: string) => string | undefined;
  resolveEffectiveChatJid?: (
    chatJid: string,
  ) => { effectiveJid: string; agentId: string | null } | null;
  onAgentMessage?: (baseChatJid: string, agentId: string) => void;
}

export interface QQOneBotConnection {
  connect(opts: QQOneBotConnectOpts): Promise<void>;
  disconnect(): Promise<void>;
  sendMessage(
    chatId: string,
    text: string,
    localImagePaths?: string[],
  ): Promise<void>;
  sendImage(
    chatId: string,
    imageBuffer: Buffer,
    mimeType: string,
    caption?: string,
    fileName?: string,
  ): Promise<void>;
  sendChatAction(chatId: string, action: 'typing'): Promise<void>;
  isConnected(): boolean;
}

// ─── Helpers ────────────────────────────────────────────────────

/**
 * Parse JID to determine chat type and extract ID.
 * private:{user_id} → { type: 'private', id: number }
 * group:{group_id} → { type: 'group', id: number }
 */
function parseOneBotChatId(
  chatId: string,
): { type: 'private' | 'group'; id: number } | null {
  if (chatId.startsWith('private:')) {
    const id = Number(chatId.slice(8));
    if (!isNaN(id)) return { type: 'private', id };
  }
  if (chatId.startsWith('group:')) {
    const id = Number(chatId.slice(6));
    if (!isNaN(id)) return { type: 'group', id };
  }
  return null;
}

/** Strip CQ codes for clean text display */
function cleanCQCodes(text: string): string {
  return text.replace(/\[CQ:[^\]]+\]/g, '').trim();
}

// ─── Factory Function ───────────────────────────────────────────

export function createQQOneBotConnection(
  config: QQOneBotConnectionConfig,
): QQOneBotConnection {
  // WebSocket state
  let ws: WebSocket | null = null;
  let heartbeatTimer: NodeJS.Timeout | null = null;
  let reconnectTimer: NodeJS.Timeout | null = null;
  let reconnectAttempts = 0;
  let lastMessageAt = 0;
  let selfId: number | null = null;
  let stopping = false;
  let readyFired = false;
  let connectOpts: QQOneBotConnectOpts | null = null;

  // Message deduplication
  const msgCache = new Map<string, number>();

  // Rate-limit rejection messages
  const rejectTimestamps = new Map<string, number>();

  function isDuplicate(msgIdKey: string): boolean {
    const now = Date.now();
    for (const [id, ts] of msgCache.entries()) {
      if (now - ts > MSG_DEDUP_TTL) {
        msgCache.delete(id);
      } else {
        break;
      }
    }
    if (msgCache.size >= MSG_DEDUP_MAX) {
      const firstKey = msgCache.keys().next().value;
      if (firstKey) msgCache.delete(firstKey);
    }
    return msgCache.has(msgIdKey);
  }

  function markSeen(msgIdKey: string): void {
    msgCache.delete(msgIdKey);
    msgCache.set(msgIdKey, Date.now());
  }

  // ─── WebSocket Lifecycle ──────────────────────────────────

  function cleanup(): void {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    if (ws) {
      ws.removeAllListeners();
      if (
        ws.readyState === WebSocket.OPEN ||
        ws.readyState === WebSocket.CONNECTING
      ) {
        ws.terminate();
      }
      ws = null;
    }
  }

  function startHeartbeat(): void {
    if (heartbeatTimer) clearInterval(heartbeatTimer);
    heartbeatTimer = setInterval(() => {
      const staleMs = Date.now() - lastMessageAt;
      if (staleMs > HEARTBEAT_STALE_MS) {
        logger.warn(
          { staleMs: Math.round(staleMs / 1000) },
          'QQOneBot no inbound traffic, forcing reconnect',
        );
        handleDisconnect();
      }
    }, HEARTBEAT_INTERVAL_MS);
  }

  function handleDisconnect(): void {
    cleanup();
    if (!stopping) scheduleReconnect();
  }

  function scheduleReconnect(): void {
    if (stopping || reconnectTimer) return;

    const delay = Math.min(
      1000 * Math.pow(2, reconnectAttempts),
      MAX_RECONNECT_DELAY_MS,
    );
    reconnectAttempts++;

    logger.info(
      { delay, attempt: reconnectAttempts },
      'QQOneBot scheduling reconnect',
    );
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      if (stopping || !connectOpts) return;
      connectWs(connectOpts);
    }, delay);
  }

  function connectWs(opts: QQOneBotConnectOpts): void {
    if (stopping) return;
    cleanup();

    const headers: Record<string, string> = {};
    if (config.accessToken) {
      headers['Authorization'] = `Bearer ${config.accessToken}`;
    }

    try {
      ws = new WebSocket(config.wsUrl, { headers });
    } catch (err) {
      logger.error({ err }, 'QQOneBot failed to create WebSocket');
      scheduleReconnect();
      return;
    }

    ws.on('open', () => {
      reconnectAttempts = 0;
      lastMessageAt = Date.now();
      logger.info('QQOneBot WebSocket connected');

      startHeartbeat();

      // Try to get login info to identify self
      void getLoginInfo().then((info) => {
        if (info?.user_id) {
          selfId = Number(info.user_id);
          logger.info(
            { selfId, nickname: info?.nickname },
            'QQOneBot bot identity',
          );
        }
        if (!readyFired) {
          readyFired = true;
          opts.onReady?.();
        }
      }).catch(() => {
        // get_login_info may not be supported by all implementations
        if (!readyFired) {
          readyFired = true;
          opts.onReady?.();
        }
      });
    });

    ws.on('message', (data) => {
      lastMessageAt = Date.now();
      try {
        const event = JSON.parse(data.toString()) as OneBotEvent;
        void handleOneBotEvent(event, opts).catch((err) => {
          logger.error({ err }, 'QQOneBot event handler error');
        });
      } catch {
        // Ignore non-JSON messages
      }
    });

    ws.on('close', () => {
      logger.info('QQOneBot WebSocket closed');
      handleDisconnect();
    });

    ws.on('error', (err) => {
      logger.error({ err }, 'QQOneBot WebSocket error');
      handleDisconnect();
    });
  }

  // ─── OneBot API (fire-and-forget + request/response) ──────

  function send(action: string, params: Record<string, unknown>): void {
    if (ws?.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ action, params }));
    }
  }

  function sendWithResponse(
    action: string,
    params: Record<string, unknown>,
    timeoutMs = 5000,
  ): Promise<any> {
    return new Promise((resolve, reject) => {
      if (ws?.readyState !== WebSocket.OPEN) {
        reject(new Error('WebSocket not open'));
        return;
      }

      const echo = Math.random().toString(36).substring(2, 15);
      const handler = (data: WebSocket.RawData) => {
        try {
          const resp = JSON.parse(data.toString());
          if (resp.echo === echo) {
            ws?.off('message', handler);
            clearTimeout(timer);
            if (resp.status === 'ok') {
              resolve(resp.data);
            } else {
              reject(new Error(resp.msg || 'API request failed'));
            }
          }
        } catch {
          // Ignore non-JSON
        }
      };

      ws.on('message', handler);
      ws.send(JSON.stringify({ action, params, echo }));

      const timer = setTimeout(() => {
        ws?.off('message', handler);
        reject(new Error('Request timeout'));
      }, timeoutMs);
    });
  }

  async function getLoginInfo(): Promise<any> {
    return sendWithResponse('get_login_info', {});
  }

  async function getMsg(messageId: number | string): Promise<any> {
    const raw = String(messageId).trim();
    const tries: Array<Record<string, unknown>> = [{ message_id: raw }];
    if (/^\d+$/.test(raw)) {
      tries.unshift({ message_id: Number.parseInt(raw, 10) });
    }
    let lastErr: unknown;
    for (const params of tries) {
      try {
        return await sendWithResponse('get_msg', params);
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr ?? new Error('get_msg failed');
  }

  async function getForwardMsg(id: string): Promise<any> {
    const raw = String(id).trim();
    const tries: Array<Record<string, unknown>> = [
      { id: raw },
      { message_id: raw },
    ];
    if (/^\d+$/.test(raw)) {
      tries.unshift({ id: Number.parseInt(raw, 10) });
    }
    let lastErr: unknown;
    for (const params of tries) {
      try {
        return await sendWithResponse('get_forward_msg', params);
      } catch (err) {
        lastErr = err;
      }
    }
    throw lastErr ?? new Error('get_forward_msg failed');
  }

  // ─── Image Handling ──────────────────────────────────────

  /** Resolve image URL from a OneBot image segment */
  function resolveImageUrl(seg: OneBotMessageSegment): string | null {
    if (seg.type !== 'image') return null;
    const d = seg.data as { file: string; url?: string };
    if (d.url && (d.url.startsWith('http://') || d.url.startsWith('https://'))) {
      return d.url;
    }
    if (d.file && (d.file.startsWith('http://') || d.file.startsWith('https://'))) {
      return d.file;
    }
    if (d.file && d.file.startsWith('base64://')) {
      return d.file; // Will handle base64 in download
    }
    return null;
  }

  /** Download an image from URL or base64, return Buffer or null */
  async function downloadImage(
    urlOrBase64: string,
  ): Promise<Buffer | null> {
    try {
      if (urlOrBase64.startsWith('base64://')) {
        return Buffer.from(urlOrBase64.slice(9), 'base64');
      }

      return await new Promise<Buffer>((resolve, reject) => {
        const doRequest = (reqUrl: string, redirects = 0) => {
          if (redirects > 5) {
            reject(new Error('Too many redirects'));
            return;
          }
          const parsed = new URL(reqUrl);
          const protocol = parsed.protocol === 'https:' ? https : http;
          const req = protocol.get(
            reqUrl,
            { timeout: 15000 },
            (res) => {
              if (
                res.statusCode &&
                res.statusCode >= 300 &&
                res.statusCode < 400 &&
                res.headers.location
              ) {
                doRequest(res.headers.location, redirects + 1);
                return;
              }
              const chunks: Buffer[] = [];
              let total = 0;
              res.on('data', (chunk: Buffer) => {
                total += chunk.length;
                if (total > MAX_FILE_SIZE) {
                  res.destroy(new Error('Image exceeds max size'));
                  return;
                }
                chunks.push(chunk);
              });
              res.on('end', () => resolve(Buffer.concat(chunks)));
              res.on('error', reject);
            },
          );
          req.on('error', reject);
          req.on('timeout', () => {
            req.destroy(new Error('Download timeout'));
          });
        };
        doRequest(urlOrBase64);
      });
    } catch (err) {
      logger.warn({ err }, 'Failed to download QQOneBot image');
      return null;
    }
  }

  // ─── Event Handling ──────────────────────────────────────

  async function handleOneBotEvent(
    event: OneBotEvent,
    opts: QQOneBotConnectOpts,
  ): Promise<void> {
    // Track self ID from events
    if (event.self_id && !selfId) {
      selfId = Number(event.self_id);
    }

    // Meta events (heartbeat, lifecycle)
    if (event.post_type === 'meta_event') {
      if (
        event.meta_event_type === 'lifecycle' &&
        event.sub_type === 'connect' &&
        event.self_id
      ) {
        selfId = event.self_id;
      }
      return;
    }

    // Handle poke → treat as message
    if (
      event.post_type === 'notice' &&
      event.notice_type === 'notify' &&
      event.sub_type === 'poke'
    ) {
      if (String(event.target_id) === String(selfId)) {
        event.post_type = 'message';
        event.message_type = event.group_id ? 'group' : 'private';
        event.raw_message = '[动作] 用户戳了你一下';
        event.message = [{ type: 'text', data: { text: event.raw_message } }];
      } else {
        return;
      }
    }

    // Only handle message events
    if (event.post_type !== 'message') return;

    // Filter self messages
    if (selfId && String(event.user_id) === String(selfId)) return;

    // Deduplication
    if (event.message_id) {
      const msgIdKey = `${event.self_id ?? ''}:${event.message_type ?? ''}:${event.group_id ?? ''}:${event.user_id ?? ''}:${String(event.message_id)}`;
      if (isDuplicate(msgIdKey)) return;
      markSeen(msgIdKey);
    }

    const isGroup = event.message_type === 'group';
    const userId = event.user_id;
    const groupId = event.group_id;
    const senderName =
      event.sender?.card || event.sender?.nickname || `QQ用户${userId}`;

    // Skip stale messages
    if (opts.ignoreMessagesBefore && event.time) {
      const msgTime = event.time * 1000; // OneBot time is in seconds
      if (msgTime < opts.ignoreMessagesBefore) return;
    }

    // Parse message segments
    let text = typeof event.raw_message === 'string' ? event.raw_message : '';
    let attachmentsJson: string | undefined;

    if (Array.isArray(event.message)) {
      let resolvedText = '';

      for (const seg of event.message) {
        switch (seg.type) {
          case 'text':
            resolvedText += seg.data?.text || '';
            break;
          case 'at': {
            const qq = seg.data?.qq;
            resolvedText += qq === 'all' ? ' @全体成员 ' : ` @${qq} `;
            break;
          }
          case 'image': {
            const imgUrl = resolveImageUrl(seg);
            if (imgUrl) {
              resolvedText += ` [图片: ${imgUrl}]`;
            } else {
              resolvedText += ' [图片]';
            }
            break;
          }
          case 'record':
            resolvedText += ` [语音消息]${seg.data?.text ? `(${seg.data.text})` : ''}`;
            break;
          case 'video':
            resolvedText += ' [视频消息]';
            break;
          case 'json':
            resolvedText += ' [卡片消息]';
            break;
          case 'forward': {
            if (seg.data?.id) {
              try {
                const forwardData = await getForwardMsg(seg.data.id);
                if (forwardData?.messages) {
                  resolvedText += '\n[转发聊天记录]:';
                  for (const m of forwardData.messages.slice(0, 10)) {
                    resolvedText += `\n${m.sender?.nickname || m.user_id}: ${cleanCQCodes(m.content || m.raw_message || '')}`;
                  }
                }
              } catch {
                resolvedText += ' [转发消息]';
              }
            }
            break;
          }
          case 'file': {
            const fileName = seg.data?.name || seg.data?.file || '未命名';
            const fileUrl = typeof seg.data?.url === 'string' ? seg.data.url : undefined;
            resolvedText += fileUrl
              ? ` [文件: ${fileName}, 下载=${fileUrl}]`
              : ` [文件: ${fileName}]`;
            break;
          }
          case 'reply':
            // Reply reference — try to fetch the original message for context
            if (seg.data?.id) {
              try {
                const origMsg = await getMsg(seg.data.id);
                if (origMsg) {
                  const origText =
                    origMsg.raw_message ||
                    (Array.isArray(origMsg.message)
                      ? origMsg.message
                          .filter((s: any) => s?.type === 'text')
                          .map((s: any) => s.data?.text || '')
                          .join('')
                      : '');
                  const origSender =
                    origMsg.sender?.card ||
                    origMsg.sender?.nickname ||
                    origMsg.user_id ||
                    '未知';
                  if (origText) {
                    resolvedText += `\n[回复 ${origSender}: ${cleanCQCodes(origText).slice(0, 200)}]\n`;
                  }
                }
              } catch {
                // Ignore failed getMsg
              }
            }
            break;
        }
      }

      if (resolvedText) text = resolvedText;

      // Try to download first image for vision
      const firstImageSeg = event.message.find(
        (seg) => seg.type === 'image',
      ) as OneBotMessageSegment | undefined;
      if (firstImageSeg) {
        const imgUrl = resolveImageUrl(firstImageSeg);
        if (imgUrl) {
          const buffer = await downloadImage(imgUrl);
          if (buffer) {
            const imageMime = detectImageMimeTypeStrict(buffer);
            if (imageMime) {
              attachmentsJson = JSON.stringify([
                {
                  type: 'image',
                  data: buffer.toString('base64'),
                  mimeType: imageMime,
                },
              ]);

              // Also save to workspace if possible
              const jid = isGroup
                ? `qqob:group:${groupId}`
                : `qqob:private:${userId}`;
              const groupFolder = opts.resolveGroupFolder?.(jid);
              if (groupFolder) {
                const ext = IMAGE_EXT_MAP[imageMime] ?? '.jpg';
                const fileName = `qqob_img_${event.message_id ?? Date.now()}${ext}`;
                try {
                  const relPath = await saveDownloadedFile(
                    groupFolder,
                    'qqob' as any,
                    fileName,
                    buffer,
                  );
                  if (relPath && !text.includes('[图片:'))
                    text = `[图片: ${relPath}]\n${text}`.trim();
                } catch (err) {
                  logger.warn({ err }, 'Failed to save QQOneBot image');
                }
              }
            }
          }
        }
      }
    }

    text = text.trim();
    if (!text && !attachmentsJson) return;

    // Build JID
    const jid = isGroup
      ? `qqob:group:${groupId}`
      : `qqob:private:${userId}`;
    const chatName = isGroup
      ? `QQ群 ${groupId}`
      : senderName;

    // ── /pair <code> command ──
    const pairMatch = text.match(/^\/pair\s+(\S+)/i);
    if (pairMatch && opts.onPairAttempt) {
      const code = pairMatch[1];
      try {
        const success = await opts.onPairAttempt(jid, chatName, code);
        const reply = success
          ? '配对成功！此聊天已连接到你的账号。'
          : '配对码无效或已过期，请在 Web 设置页重新生成。';
        if (isGroup && groupId) {
          send('send_group_msg', { group_id: groupId, message: reply });
        } else if (userId) {
          send('send_private_msg', { user_id: userId, message: reply });
        }
      } catch (err) {
        logger.error({ err, jid }, 'QQOneBot pair attempt error');
        const errMsg = '配对失败，请稍后重试。';
        if (isGroup && groupId) {
          send('send_group_msg', { group_id: groupId, message: errMsg });
        } else if (userId) {
          send('send_private_msg', { user_id: userId, message: errMsg });
        }
      }
      return;
    }

    // ── Authorization check ──
    if (!opts.isChatAuthorized(jid)) {
      const now = Date.now();
      const lastReject = rejectTimestamps.get(jid) ?? 0;
      if (now - lastReject >= REJECT_COOLDOWN_MS) {
        rejectTimestamps.set(jid, now);
        const rejectMsg =
          '此聊天尚未配对。请发送 /pair <code> 进行配对。\n你可以在 Web 设置页生成配对码。';
        if (isGroup && groupId) {
          send('send_group_msg', { group_id: groupId, message: rejectMsg });
        } else if (userId) {
          send('send_private_msg', { user_id: userId, message: rejectMsg });
        }
      }
      return;
    }

    // ── Authorized: process message ──
    storeChatMetadata(jid, new Date().toISOString());
    updateChatName(jid, chatName);
    opts.onNewChat(jid, chatName);

    // Handle slash commands
    const slashMatch = text.match(/^\/(\S+)(?:\s+(.*))?$/i);
    if (slashMatch && opts.onCommand) {
      const cmdBody = (
        slashMatch[1] + (slashMatch[2] ? ' ' + slashMatch[2] : '')
      ).trim();
      try {
        const reply = await opts.onCommand(jid, cmdBody);
        if (reply) {
          if (isGroup && groupId) {
            send('send_group_msg', {
              group_id: groupId,
              message: markdownToPlainText(reply),
            });
          } else if (userId) {
            send('send_private_msg', {
              user_id: userId,
              message: markdownToPlainText(reply),
            });
          }
          return;
        }
      } catch (err) {
        logger.error({ jid, err }, 'QQOneBot slash command failed');
        const errMsg = '命令执行失败，请稍后重试';
        if (isGroup && groupId) {
          send('send_group_msg', { group_id: groupId, message: errMsg });
        } else if (userId) {
          send('send_private_msg', { user_id: userId, message: errMsg });
        }
        return;
      }
    }

    // Route and store
    const agentRouting = opts.resolveEffectiveChatJid?.(jid);
    const targetJid = agentRouting?.effectiveJid ?? jid;

    const id = crypto.randomUUID();
    const timestamp = event.time
      ? new Date(event.time * 1000).toISOString()
      : new Date().toISOString();
    const senderId = `qqob:${userId}`;

    storeChatMetadata(targetJid, timestamp);
    storeMessageDirect(id, targetJid, senderId, senderName, text, timestamp, false, {
      attachments: attachmentsJson,
      sourceJid: jid,
    });

    broadcastNewMessage(
      targetJid,
      {
        id,
        chat_jid: targetJid,
        source_jid: jid,
        sender: senderId,
        sender_name: senderName,
        content: text,
        timestamp,
        attachments: attachmentsJson,
        is_from_me: false,
      },
      agentRouting?.agentId ?? undefined,
    );
    notifyNewImMessage();

    if (agentRouting?.agentId) {
      opts.onAgentMessage?.(jid, agentRouting.agentId);
      logger.info(
        { jid, effectiveJid: targetJid, agentId: agentRouting.agentId },
        'QQOneBot message routed to agent',
      );
    } else {
      logger.info(
        { jid, sender: senderName, msgId: event.message_id },
        'QQOneBot message stored',
      );
    }
  }

  // ─── Message Sending ─────────────────────────────────────

  function sendOneBotMsg(
    type: 'private' | 'group',
    targetId: number,
    message: string | OneBotMessage,
  ): void {
    if (type === 'private') {
      send('send_private_msg', { user_id: targetId, message });
    } else {
      send('send_group_msg', { group_id: targetId, message });
    }
  }

  // ─── Connection Interface ─────────────────────────────────

  const connection: QQOneBotConnection = {
    async connect(opts: QQOneBotConnectOpts): Promise<void> {
      if (!config.wsUrl) {
        logger.info('QQOneBot wsUrl not configured, skipping');
        return;
      }

      stopping = false;
      readyFired = false;
      reconnectAttempts = 0;
      selfId = null;
      connectOpts = opts;

      connectWs(opts);
    },

    async disconnect(): Promise<void> {
      stopping = true;
      connectOpts = null;
      cleanup();

      msgCache.clear();
      rejectTimestamps.clear();
      selfId = null;
      logger.info('QQOneBot disconnected');
    },

    async sendMessage(
      chatId: string,
      text: string,
      localImagePaths?: string[],
    ): Promise<void> {
      const parsed = parseOneBotChatId(chatId);
      if (!parsed) {
        logger.error({ chatId }, 'Invalid QQOneBot chat ID format');
        return;
      }

      try {
        const plainText = markdownToPlainText(text);
        const chunks = splitTextChunks(plainText, MSG_SPLIT_LIMIT);

        for (const chunk of chunks) {
          sendOneBotMsg(parsed.type, parsed.id, chunk);
          // Small delay between chunks to avoid rate limiting
          if (chunks.length > 1) {
            await new Promise((r) => setTimeout(r, 500));
          }
        }

        // Send images if provided
        if (localImagePaths?.length) {
          for (const imgPath of localImagePaths) {
            const segments: OneBotMessage = [
              {
                type: 'image',
                data: { file: `file://${imgPath}` },
              },
            ];
            sendOneBotMsg(parsed.type, parsed.id, segments);
          }
        }

        logger.info({ chatId }, 'QQOneBot message sent');
      } catch (err) {
        logger.error({ err, chatId }, 'Failed to send QQOneBot message');
        throw err;
      }
    },

    async sendImage(
      chatId: string,
      imageBuffer: Buffer,
      _mimeType: string,
      caption?: string,
      _fileName?: string,
    ): Promise<void> {
      const parsed = parseOneBotChatId(chatId);
      if (!parsed) {
        logger.error({ chatId }, 'Invalid QQOneBot chat ID format for image');
        return;
      }

      try {
        // Send caption first if provided
        if (caption) {
          sendOneBotMsg(parsed.type, parsed.id, markdownToPlainText(caption));
          await new Promise((r) => setTimeout(r, 300));
        }

        // Send image as base64
        const base64Data = imageBuffer.toString('base64');
        const segments: OneBotMessage = [
          {
            type: 'image',
            data: { file: `base64://${base64Data}` },
          },
        ];
        sendOneBotMsg(parsed.type, parsed.id, segments);

        logger.info({ chatId }, 'QQOneBot image sent');
      } catch (err) {
        logger.error({ err, chatId }, 'Failed to send QQOneBot image');
        throw err;
      }
    },

    async sendChatAction(_chatId: string, _action: 'typing'): Promise<void> {
      // Try to set input status (supported by NapCat)
      const parsed = parseOneBotChatId(_chatId);
      if (!parsed) return;

      try {
        if (parsed.type === 'group') {
          await sendWithResponse(
            'set_input_status',
            { group_id: parsed.id, user_id: selfId ?? 0, event_type: 1 },
            3000,
          );
        }
      } catch {
        // set_input_status is optional, ignore failures silently
      }
    },

    isConnected(): boolean {
      return ws !== null && ws.readyState === WebSocket.OPEN;
    },
  };

  return connection;
}
