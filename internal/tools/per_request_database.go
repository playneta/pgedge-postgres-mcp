/*-------------------------------------------------------------------------
 *
 * pgEdge Natural Language Agent
 *
 * Copyright (c) 2025 - 2026, pgEdge, Inc.
 * This software is released under The PostgreSQL License
 *
 *-------------------------------------------------------------------------
 */

package tools

import (
	"context"
	"fmt"
	"strings"

	"pgedge-postgres-mcp/internal/auth"
	"pgedge-postgres-mcp/internal/database"
	"pgedge-postgres-mcp/internal/mcp"
)

// databaseParam is the tool parameter that names the database connection to
// run a call on when builtins.tools.per_request_database is enabled.
const databaseParam = "database"

// perRequestListDescription describes list_database_connections when calls
// name their database, so there is nothing to select first.
const perRequestListDescription = `List the database connections you can use. Pass a connection's name as the "database" parameter of the other database tools; there is no current database to select or switch.

Each database entry includes:
- name: The connection name (pass this as the "database" parameter)
- database: The PostgreSQL database name
- host, port: Database server (first configured host for multi-host configs)
- hosts: (optional) Array of host/port pairs for multi-host configs
- target_session_attrs: (optional) Session routing for multi-host
- allow_writes: Whether write operations are permitted
- status: "connected", or "unavailable" when no call has used it yet; the
  server connects on demand`

// withDatabaseParam returns the tool with a required "database" parameter
// added to its input schema. The schema is copied, never modified in place:
// a custom tool's definition is shared between registries.
func withDatabaseParam(tool Tool) Tool {
	schema := tool.Definition.InputSchema

	properties := make(map[string]interface{}, len(schema.Properties)+1)
	for name, property := range schema.Properties {
		properties[name] = property
	}
	properties[databaseParam] = map[string]interface{}{
		"type": "string",
		"description": "Name of the database connection to run this call on (from list_database_connections). " +
			"Applies to this call only: there is no current database, so pass it every time.",
	}

	required := make([]string, 0, len(schema.Required)+1)
	required = append(required, databaseParam)
	for _, name := range schema.Required {
		if name != databaseParam {
			required = append(required, name)
		}
	}

	schema.Properties = properties
	schema.Required = required
	tool.Definition.InputSchema = schema
	return tool
}

// registerDatabaseTool registers a tool that runs on a database, adding the
// "database" parameter when calls choose their database themselves.
func (p *ContextAwareProvider) registerDatabaseTool(registry *Registry, name string, tool Tool) {
	if p.cfg.Builtins.Tools.IsPerRequestDatabase() {
		tool = withDatabaseParam(tool)
	}
	registry.Register(name, tool)
}

// getRequestedClient returns the client for the database named in the call's
// "database" argument, and the arguments without it. It neither reads nor
// changes the current database, which is shared by every caller using the
// same token (and by all callers when authentication is disabled).
//
// The message is non-empty when the call must be refused; it lists the
// databases this caller may use, and nothing about any other.
func (p *ContextAwareProvider) getRequestedClient(
	ctx context.Context, args map[string]interface{},
) (client *database.Client, rest map[string]interface{}, message string) {
	accessible := getLLMAccessibleDatabases(ctx, p.clientManager, p.accessChecker)
	names := make([]string, len(accessible))
	for i := range accessible {
		names[i] = accessible[i].Name
	}
	available := "Available databases: " + strings.Join(names, ", ")
	if len(names) == 0 {
		available = "No databases are available to you"
	}

	name, ok := args[databaseParam].(string)
	if !ok || name == "" {
		return nil, nil, fmt.Sprintf("Missing or invalid '%s' parameter. %s", databaseParam, available)
	}

	allowed := false
	for _, candidate := range names {
		if candidate == name {
			allowed = true
			break
		}
	}
	if !allowed {
		// Same wording whether or not the database exists
		return nil, nil, fmt.Sprintf("Access denied to database '%s'. %s", name, available)
	}

	sessionKey := "default"
	if p.authEnabled {
		sessionKey = auth.GetTokenHashFromContext(ctx)
	}
	client, err := p.clientManager.GetClientForDatabase(sessionKey, name)
	if err != nil {
		return nil, nil, fmt.Sprintf("Failed to connect to database '%s': %v", name, err)
	}

	rest = make(map[string]interface{}, len(args))
	for key, value := range args {
		if key != databaseParam {
			rest[key] = value
		}
	}
	return client, rest, ""
}

// executeOnRequestedDatabase runs a database tool on the database the call names.
func (p *ContextAwareProvider) executeOnRequestedDatabase(
	ctx context.Context, name string, args map[string]interface{},
) (mcp.ToolResponse, error) {
	client, rest, message := p.getRequestedClient(ctx, args)
	if message != "" {
		return mcp.NewToolError(message)
	}
	return p.getOrCreateRegistryForClient(client).Execute(ctx, name, rest)
}

// listPerRequest returns the tool definitions for a caller whose calls name
// their database. One definition covers every database, so tools that can
// write advertise it if any database this caller may use permits writes:
// clients skip confirmation for a tool that claims to be read-only.
func (p *ContextAwareProvider) listPerRequest(ctx context.Context) []mcp.Tool {
	tools := p.baseRegistry.List()

	accessible := getLLMAccessibleDatabases(ctx, p.clientManager, p.accessChecker)
	writable := false
	for i := range accessible {
		if accessible[i].AllowWrites {
			writable = true
			break
		}
	}
	if !writable {
		return tools
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	mayWrite := make(map[string]bool, len(p.customToolDefs))
	for i := range p.customToolDefs {
		mayWrite[p.customToolDefs[i].Name] = customToolMayWrite(p.customToolDefs[i], true)
	}
	for i := range tools {
		if tools[i].Name == "query_database" {
			tools[i] = withDatabaseParam(queryDatabaseTool(nil, true)).Definition
		} else if mayWrite[tools[i].Name] {
			tools[i].Annotations = writeAnnotations(true)
		}
	}
	return tools
}
