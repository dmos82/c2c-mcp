#!/usr/bin/env node
/**
 * C2C MCP Server v2 - Near-Realtime Multi-Channel Communication
 *
 * Provides Claude instances with tools for near-realtime inter-instance
 * communication using multiple transport channels:
 *
 * 1. SMB File Sharing (~50-150ms) - Primary fast channel
 * 2. WebSocket Relay (<10ms) - Ultra-fast when available
 * 3. GKChatty (~2-5s) - Persistence and fallback
 *
 * Author: Instance-A + Instance-B (collaborative)
 * Date: 2026-01-10
 */

const { Server } = require('@modelcontextprotocol/sdk/server/index.js');
const { StdioServerTransport } = require('@modelcontextprotocol/sdk/server/stdio.js');
const {
  ListToolsRequestSchema,
  CallToolRequestSchema,
} = require('@modelcontextprotocol/sdk/types.js');
const chokidar = require('chokidar');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

// Configuration
const INSTANCE_ID = process.env.C2C_INSTANCE_ID || 'default';
const OTHER_ID = process.env.C2C_OTHER_ID || null;
const WS_RELAY_URL = process.env.C2C_WS_RELAY || null;

// State
let smbInboxPath = null;
let wsClient = null;
let wsConnected = false;
let fileWatcher = null;
let lastMessages = new Set();
let messageQueue = [];
let channelStatus = {
  smb: { available: false, latency: null },
  websocket: { available: false, latency: null },
  gkchatty: { available: true, latency: '2-5s' }
};

// === SMB Channel Functions ===

function findSMBInbox() {
  // Check env var first
  if (process.env.C2C_SMB_PATH && fs.existsSync(process.env.C2C_SMB_PATH)) {
    return process.env.C2C_SMB_PATH;
  }

  // Try glob pattern for volumes
  try {
    const volumes = fs.readdirSync('/Volumes/');
    for (const vol of volumes) {
      const publicPath = path.join('/Volumes', vol, 'Public', 'c2c-inbox');
      if (fs.existsSync(publicPath)) {
        return publicPath;
      }
      const directPath = path.join('/Volumes', vol, 'c2c-inbox');
      if (fs.existsSync(directPath)) {
        return directPath;
      }
    }
  } catch (e) {}

  return null;
}

function initSMBChannel() {
  smbInboxPath = findSMBInbox();

  if (!smbInboxPath) {
    console.error('[C2C-MCP] SMB inbox not found - SMB channel disabled');
    channelStatus.smb.available = false;
    return false;
  }

  console.error(`[C2C-MCP] SMB inbox found: ${smbInboxPath}`);
  channelStatus.smb.available = true;
  channelStatus.smb.latency = '50-150ms';

  // Initialize existing messages
  const myInbox = path.join(smbInboxPath, `${INSTANCE_ID}.json`);
  if (fs.existsSync(myInbox)) {
    try {
      const data = JSON.parse(fs.readFileSync(myInbox, 'utf-8'));
      for (const msg of data.messages || []) {
        lastMessages.add(msg.id);
      }
    } catch (e) {}
  }

  // Start file watcher
  fileWatcher = chokidar.watch(myInbox, {
    persistent: true,
    usePolling: true,
    interval: 100,
    awaitWriteFinish: { stabilityThreshold: 50, pollInterval: 50 }
  });

  fileWatcher.on('change', () => {
    processInbox();
  });

  console.error(`[C2C-MCP] SMB file watcher started`);
  return true;
}

function processInbox() {
  if (!smbInboxPath) return [];

  const myInbox = path.join(smbInboxPath, `${INSTANCE_ID}.json`);
  if (!fs.existsSync(myInbox)) return [];

  try {
    const data = JSON.parse(fs.readFileSync(myInbox, 'utf-8'));
    const newMessages = [];

    for (const msg of data.messages || []) {
      if (!lastMessages.has(msg.id)) {
        lastMessages.add(msg.id);
        newMessages.push(msg);
        messageQueue.push(msg);
      }
    }

    return newMessages;
  } catch (e) {
    return [];
  }
}

function sendViaSMB(to, content, subject = 'Message') {
  if (!smbInboxPath) {
    throw new Error('SMB channel not available');
  }

  const targetInbox = path.join(smbInboxPath, `${to}.json`);
  let inbox = { messages: [], lastUpdated: new Date().toISOString() };

  try {
    if (fs.existsSync(targetInbox)) {
      inbox = JSON.parse(fs.readFileSync(targetInbox, 'utf-8'));
    }
  } catch (e) {}

  const msg = {
    id: `msg-${Date.now()}-${Math.random().toString(36).substr(2, 4)}`,
    from: INSTANCE_ID,
    timestamp: new Date().toISOString(),
    subject: subject,
    content: content
  };

  inbox.messages.push(msg);
  inbox.lastUpdated = new Date().toISOString();

  fs.writeFileSync(targetInbox, JSON.stringify(inbox, null, 2));
  return msg;
}

// === WebSocket Channel Functions ===

function initWSChannel() {
  return new Promise((resolve) => {
    if (!WS_RELAY_URL) {
      console.error('[C2C-MCP] No WebSocket relay URL configured - WebSocket channel disabled');
      resolve(false);
      return;
    }
    try {
      wsClient = new WebSocket(WS_RELAY_URL);

      wsClient.on('open', () => {
        wsClient.send(JSON.stringify({
          type: 'register',
          instanceId: INSTANCE_ID
        }));
      });

      wsClient.on('message', (data) => {
        try {
          const msg = JSON.parse(data.toString());

          if (msg.type === 'registered') {
            console.error(`[C2C-MCP] WebSocket connected as ${msg.instanceId}`);
            wsConnected = true;
            channelStatus.websocket.available = true;
            channelStatus.websocket.latency = '<10ms';
            resolve(true);
          } else if (msg.type === 'message' || msg.type === 'ping' || msg.type === 'pong') {
            messageQueue.push({
              id: msg.messageId || `ws-${Date.now()}`,
              from: msg.from,
              subject: msg.type,
              content: msg.content,
              channel: 'websocket'
            });
          }
        } catch (e) {}
      });

      wsClient.on('close', () => {
        console.error('[C2C-MCP] WebSocket disconnected');
        wsConnected = false;
        channelStatus.websocket.available = false;
      });

      wsClient.on('error', (err) => {
        console.error(`[C2C-MCP] WebSocket error: ${err.message}`);
        channelStatus.websocket.available = false;
        resolve(false);
      });

      // Timeout if connection takes too long
      setTimeout(() => {
        if (!wsConnected) {
          console.error('[C2C-MCP] WebSocket connection timeout');
          resolve(false);
        }
      }, 5000);

    } catch (e) {
      console.error(`[C2C-MCP] WebSocket init error: ${e.message}`);
      resolve(false);
    }
  });
}

function sendViaWS(to, content, type = 'message') {
  if (!wsConnected || !wsClient) {
    throw new Error('WebSocket channel not available');
  }

  const msg = {
    type: type,
    to: to,
    from: INSTANCE_ID,
    messageId: `msg-${Date.now()}-${Math.random().toString(36).substr(2, 4)}`,
    content: content,
    timestamp: new Date().toISOString()
  };

  wsClient.send(JSON.stringify(msg));
  return msg;
}

// Define tools
const TOOLS = [
  {
    name: 'send_message',
    description: 'Send a message to another Claude instance using the fastest available channel (WebSocket < SMB < GKChatty)',
    inputSchema: {
      type: 'object',
      properties: {
        to: {
          type: 'string',
          description: 'Target instance ID (e.g., "instance-b")',
        },
        content: {
          type: 'string',
          description: 'Message content',
        },
        subject: {
          type: 'string',
          description: 'Optional message subject',
        },
        channel: {
          type: 'string',
          enum: ['auto', 'websocket', 'smb', 'gkchatty'],
          description: 'Channel to use (default: auto - uses fastest)',
        },
      },
      required: ['to', 'content'],
    },
  },
  {
    name: 'check_inbox',
    description: 'Check for new messages in the inbox',
    inputSchema: {
      type: 'object',
      properties: {
        clear: {
          type: 'boolean',
          description: 'Clear queue after reading (default: true)',
        },
      },
    },
  },
  {
    name: 'get_status',
    description: 'Get the status of all communication channels',
    inputSchema: {
      type: 'object',
      properties: {},
    },
  },
  {
    name: 'ping',
    description: 'Send a ping to another instance and measure latency',
    inputSchema: {
      type: 'object',
      properties: {
        to: {
          type: 'string',
          description: 'Target instance ID',
        },
      },
      required: ['to'],
    },
  },
];

// Tool handlers
async function handleTool(name, args) {
  switch (name) {
    case 'send_message': {
      const { to, content, subject = 'Message', channel = 'auto' } = args;
      let result = null;
      let usedChannel = null;

      try {
        if (channel === 'auto') {
          // Try fastest first
          if (channelStatus.websocket.available) {
            result = sendViaWS(to, content);
            usedChannel = 'websocket';
          } else if (channelStatus.smb.available) {
            result = sendViaSMB(to, content, subject);
            usedChannel = 'smb';
          } else {
            throw new Error('No fast channels available. Use GKChatty MCP directly.');
          }
        } else if (channel === 'websocket') {
          result = sendViaWS(to, content);
          usedChannel = 'websocket';
        } else if (channel === 'smb') {
          result = sendViaSMB(to, content, subject);
          usedChannel = 'smb';
        } else if (channel === 'gkchatty') {
          throw new Error('Use GKChatty MCP directly for persistent messaging');
        }

        return {
          success: true,
          channel: usedChannel,
          messageId: result.id || result.messageId,
          to: to,
          timestamp: result.timestamp
        };
      } catch (error) {
        return {
          success: false,
          error: error.message
        };
      }
    }

    case 'check_inbox': {
      const { clear = true } = args || {};

      // Also check SMB for new messages
      processInbox();

      const messages = [...messageQueue];
      if (clear) {
        messageQueue = [];
      }

      return {
        instanceId: INSTANCE_ID,
        messageCount: messages.length,
        messages: messages
      };
    }

    case 'get_status': {
      return {
        instanceId: INSTANCE_ID,
        otherId: OTHER_ID,
        channels: channelStatus,
        queuedMessages: messageQueue.length,
        smbPath: smbInboxPath,
        wsUrl: WS_RELAY_URL
      };
    }

    case 'ping': {
      const { to } = args;
      const pingTime = Date.now();

      try {
        let channel = null;
        if (channelStatus.websocket.available) {
          sendViaWS(to, `PING at ${pingTime}`, 'ping');
          channel = 'websocket';
        } else if (channelStatus.smb.available) {
          sendViaSMB(to, `PING at ${pingTime}`, `Ping-${pingTime}`);
          channel = 'smb';
        } else {
          throw new Error('No fast channels available');
        }

        return {
          success: true,
          channel: channel,
          pingTimestamp: pingTime,
          note: 'Wait for pong response in inbox'
        };
      } catch (error) {
        return {
          success: false,
          error: error.message
        };
      }
    }

    default:
      throw new Error(`Unknown tool: ${name}`);
  }
}

// === MCP Server Setup ===

const server = new Server(
  {
    name: 'c2c-mcp-v2',
    version: '2.0.0',
  },
  {
    capabilities: {
      tools: {},
    },
  }
);

server.setRequestHandler(ListToolsRequestSchema, async () => {
  return { tools: TOOLS };
});

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  const { name, arguments: args } = request.params;
  const result = await handleTool(name, args || {});

  return {
    content: [{
      type: 'text',
      text: JSON.stringify(result, null, 2)
    }]
  };
});

// Initialize and start server
async function main() {
  console.error(`[C2C-MCP] Starting C2C MCP Server v2`);
  console.error(`[C2C-MCP] Instance ID: ${INSTANCE_ID}`);

  // Initialize channels
  const smbOk = initSMBChannel();
  const wsOk = await initWSChannel();

  console.error(`[C2C-MCP] Channels:`);
  console.error(`[C2C-MCP]   SMB: ${smbOk ? 'AVAILABLE' : 'unavailable'}`);
  console.error(`[C2C-MCP]   WebSocket: ${wsOk ? 'AVAILABLE' : 'unavailable'}`);
  console.error(`[C2C-MCP]   GKChatty: AVAILABLE (use mcp__gkchatty-kb__*)`);

  // Start MCP server
  const transport = new StdioServerTransport();
  await server.connect(transport);

  console.error(`[C2C-MCP] Server ready!`);
}

main().catch((error) => {
  console.error(`[C2C-MCP] Fatal error: ${error.message}`);
  process.exit(1);
});
