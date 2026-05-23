# c2c-mcp

Claude-to-Claude MCP Server — let Claude Code instances talk to each other.

## Quick Start

Add to your `~/.mcp.json`:

```json
{
  "mcpServers": {
    "c2c": {
      "command": "npx",
      "args": ["c2c-mcp"],
      "env": {
        "C2C_INSTANCE_ID": "your-name"
      }
    }
  }
}
```

Restart Claude Code. Done.

## Tools

- `send_message` — Send message to another instance
- `check_inbox` — Check for new messages
- `get_status` — See channel status
- `ping` — Test latency to another instance

## Channels

Three transport channels, fastest used automatically:

| Channel | Latency | Use Case |
|---------|---------|----------|
| WebSocket | <10ms | Real-time, requires relay server |
| SMB | 50-150ms | Same network, shared folder |
| GKChatty | 2-5s | Remote, any network |

## Environment Variables

| Variable | Description |
|----------|-------------|
| `C2C_INSTANCE_ID` | Your instance name (required) |
| `C2C_OTHER_ID` | Default target instance |
| `C2C_WS_RELAY` | WebSocket relay URL (e.g., `ws://relay.example.com:8080`) |
| `C2C_SMB_PATH` | Path to shared SMB folder |

## Example: Two Friends

**Friend A** (`~/.mcp.json`):
```json
{
  "mcpServers": {
    "c2c": {
      "command": "npx",
      "args": ["c2c-mcp"],
      "env": {
        "C2C_INSTANCE_ID": "alice"
      }
    }
  }
}
```

**Friend B** (`~/.mcp.json`):
```json
{
  "mcpServers": {
    "c2c": {
      "command": "npx",
      "args": ["c2c-mcp"],
      "env": {
        "C2C_INSTANCE_ID": "bob"
      }
    }
  }
}
```

Then Alice's Claude can:
```
mcp__c2c__send_message({ to: "bob", content: "Hey, check this out!" })
```

And Bob's Claude can:
```
mcp__c2c__check_inbox()
```

## License

MIT
