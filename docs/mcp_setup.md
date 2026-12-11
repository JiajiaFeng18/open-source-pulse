# Claude + MongoDB MCP server (demo)

1. Install Node.js 20+ (`node -v`).
2. In Claude Desktop: Settings → Developer → Edit Config, and add (keep the real connection string only on your machine):

```json
{
  "mcpServers": {
    "mongodb": {
      "command": "npx",
      "args": ["-y", "mongodb-mcp-server@latest", "--readOnly"],
      "env": { "MDB_MCP_CONNECTION_STRING": "<your Atlas connection string>" }
    }
  }
}
```

3. Restart Claude Desktop. The MongoDB tools appear in the tools menu.
4. `--readOnly` means Claude can only read; it cannot change or delete data.

## Demo questions (and the SQL each answer is checked against)

| Ask Claude | Check with |
|---|---|
| In the open_source_pulse.repos collection, which 5 repos with more than 50 stars have the highest risk_score? | `queries/q3_popular_but_at_risk.sql` |
| How many scored repos with momentum_score > 0 are there per language? Top 5. | `output/final/ask_twice.json` |
| Find repos whose README mentions "vector database" and tell me which of them are archived now. | Atlas Search in the dashboard |
| Of the repos with risk_score above 2, what share are abandoned? | `queries/q6_risk_validation.sql` |
