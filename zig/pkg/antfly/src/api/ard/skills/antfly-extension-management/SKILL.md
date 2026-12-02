# Antfly Extension Management

Use this skill when an agent needs to inspect or manage Antfly extensions.

Use `/extensions/v1` for package and lifecycle operations: install, configure, enable, disable and inspect.

An extension's MCP tools are served at `/mcp/v1/extensions/{extension}` only after the extension is
installed, enabled and visible to the tenant identity. Extensions may also contribute their own skills, which
appear in the same skills listing as Antfly's built-in skills.

Never expose extension tools through ARD that the same identity cannot list through MCP.
