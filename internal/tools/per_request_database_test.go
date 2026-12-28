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
	"sync"
	"testing"

	"pgedge-postgres-mcp/internal/config"
	"pgedge-postgres-mcp/internal/database"
	"pgedge-postgres-mcp/internal/definitions"
	"pgedge-postgres-mcp/internal/mcp"
	"pgedge-postgres-mcp/internal/resources"
)

// newPerRequestProvider returns a provider with authentication disabled, the
// case in which every caller shares one session key.
func newPerRequestProvider(t *testing.T, dbs []config.NamedDatabaseConfig) (*ContextAwareProvider, *database.ClientManager) {
	t.Helper()
	enabled := true
	cfg := &config.Config{Databases: dbs}
	cfg.Builtins.Tools.PerRequestDatabase = &enabled
	cm := database.NewClientManager(dbs)
	t.Cleanup(func() { cm.CloseAll() }) //nolint:errcheck // test cleanup
	reg := resources.NewContextAwareRegistry(cm, false, nil, cfg)
	return NewContextAwareProvider(cm, reg, false, database.NewClient(nil), cfg, nil, "", nil, 0, nil), cm
}

func findTool(tools []mcp.Tool, name string) *mcp.Tool {
	for i := range tools {
		if tools[i].Name == name {
			return &tools[i]
		}
	}
	return nil
}

func TestPerRequestDatabase_ToolDefinitions(t *testing.T) {
	provider, _ := newPerRequestProvider(t, []config.NamedDatabaseConfig{{Name: "a"}, {Name: "b"}})
	tools := provider.ListContext(context.Background())

	for _, name := range []string{"query_database", "get_schema_info", "similarity_search", "execute_explain", "count_rows"} {
		tool := findTool(tools, name)
		if tool == nil {
			t.Fatalf("%s is not listed", name)
		}
		if _, ok := tool.InputSchema.Properties["database"]; !ok {
			t.Errorf("%s has no 'database' property", name)
		}
		if len(tool.InputSchema.Required) == 0 || tool.InputSchema.Required[0] != "database" {
			t.Errorf("%s does not require 'database': %v", name, tool.InputSchema.Required)
		}
	}
	if findTool(tools, "list_database_connections") == nil {
		t.Error("list_database_connections must be listed: callers need the names")
	}
	if findTool(tools, "select_database_connection") != nil {
		t.Error("select_database_connection must not be listed")
	}
	if hint := findTool(tools, "query_database").Annotations.ReadOnlyHint; hint == nil || !*hint {
		t.Error("query_database must be read-only when no database allows writes")
	}
}

func TestPerRequestDatabase_AdvertisesWrites(t *testing.T) {
	provider, _ := newPerRequestProvider(t, []config.NamedDatabaseConfig{{Name: "a"}, {Name: "b", AllowWrites: true}})
	tool := findTool(provider.ListContext(context.Background()), "query_database")
	if tool.Annotations.ReadOnlyHint == nil || *tool.Annotations.ReadOnlyHint {
		t.Error("query_database must not claim to be read-only when a database allows writes")
	}
	if _, ok := tool.InputSchema.Properties["database"]; !ok {
		t.Error("the write-enabled definition lost the 'database' property")
	}
}

func TestPerRequestDatabase_DisabledByDefault(t *testing.T) {
	cfg := &config.Config{}
	cm := database.NewClientManagerWithConfig(nil)
	reg := resources.NewContextAwareRegistry(cm, false, nil, cfg)
	provider := NewContextAwareProvider(cm, reg, false, database.NewClient(nil), cfg, nil, "", nil, 0, nil)
	if _, ok := findTool(provider.List(), "query_database").InputSchema.Properties["database"]; ok {
		t.Error("'database' must not be added unless per_request_database is enabled")
	}
}

func TestPerRequestDatabase_Refusals(t *testing.T) {
	hidden := false
	provider, _ := newPerRequestProvider(t, []config.NamedDatabaseConfig{
		{Name: "a"}, {Name: "b"}, {Name: "secret", AllowLLMSwitching: &hidden},
	})
	for name, args := range map[string]map[string]interface{}{
		"missing":      {"query": "SELECT 1"},
		"empty":        {"query": "SELECT 1", "database": ""},
		"not a string": {"query": "SELECT 1", "database": 7},
		"unknown":      {"query": "SELECT 1", "database": "nope"},
		"hidden":       {"query": "SELECT 1", "database": "secret"},
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := provider.Execute(context.Background(), "query_database", args)
			if err != nil || !resp.IsError {
				t.Fatalf("expected a tool error, got %+v, %v", resp, err)
			}
			if text := resp.Content[0].Text; !strings.HasSuffix(text, "Available databases: a, b") {
				t.Errorf("unexpected message: %s", text)
			}
		})
	}
}

func TestPerRequestDatabase_SelectIsNotAvailable(t *testing.T) {
	provider, _ := newPerRequestProvider(t, []config.NamedDatabaseConfig{{Name: "a"}})
	resp, err := provider.Execute(context.Background(), "select_database_connection", map[string]interface{}{"name": "a"})
	if err != nil || !resp.IsError {
		t.Fatalf("expected select_database_connection to be refused, got %+v, %v", resp, err)
	}
}

func TestPerRequestDatabase_CustomToolClash(t *testing.T) {
	provider, _ := newPerRequestProvider(t, []config.NamedDatabaseConfig{{Name: "a"}})
	err := provider.RegisterCustomTool(definitions.ToolDefinition{
		Name: "mine", Type: "sql", SQL: "SELECT 1",
		InputSchema: definitions.ToolInputSchema{
			Type:       "object",
			Properties: map[string]definitions.ToolProperty{"database": {Type: "string"}},
		},
	})
	if err == nil {
		t.Error("expected an error for a custom tool with its own 'database' parameter")
	}
}

// TestPerRequestDatabase_Concurrent runs interleaved calls from callers that
// share a session key, and checks each answer comes from the database that
// call named. It also covers a database added by a configuration reload.
func TestPerRequestDatabase_Concurrent(t *testing.T) {
	base := testDBConfig(t)
	names := []string{"postgres", "second"}
	dbs := make([]config.NamedDatabaseConfig, len(names))
	for i, name := range names {
		dbs[i] = *base
		dbs[i].Name = "conn-" + name
		dbs[i].Database = name
	}
	provider, cm := newPerRequestProvider(t, dbs[:1])
	cm.UpdateDatabaseConfigs(dbs)

	var wg sync.WaitGroup
	for i := 0; i < 60; i++ {
		wg.Add(1)
		go func(want string) {
			defer wg.Done()
			resp, err := provider.Execute(context.Background(), "query_database", map[string]interface{}{
				"database": "conn-" + want,
				"query":    "SELECT 'in=' || current_database() AS db, pg_sleep(0.01)",
			})
			if err != nil || resp.IsError {
				t.Errorf("query on %s failed: %+v, %v", want, resp, err)
				return
			}
			if !strings.Contains(resp.Content[0].Text, fmt.Sprintf("in=%s", want)) {
				t.Errorf("asked for %s, got: %s", want, resp.Content[0].Text)
			}
		}(names[i%len(names)])
	}
	wg.Wait()
}
