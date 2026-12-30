/*-------------------------------------------------------------------------
 *
 * pgEdge Natural Language Agent
 *
 * Copyright (c) 2025 - 2026, pgEdge, Inc.
 * This software is released under The PostgreSQL License
 *
 *-------------------------------------------------------------------------
 */

package database

import (
	"context"
	"net"
	"os"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"pgedge-postgres-mcp/internal/config"
)

// discoveryServer returns a template entry for the test server and a function
// that runs statements on it.
func discoveryServer(t *testing.T) (config.NamedDatabaseConfig, func(string)) {
	t.Helper()
	if os.Getenv("TEST_PGEDGE_POSTGRES_CONNECTION_STRING") == "" {
		t.Skip("TEST_PGEDGE_POSTGRES_CONNECTION_STRING not set, skipping database test")
	}

	entry := *testDBConfig(t)
	conn, err := pgx.Connect(t.Context(), entry.BuildConnectionString())
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })

	entry.Name = "apps"
	entry.DatabasePattern = "discovery_app_*"
	return entry, func(statement string) {
		t.Helper()
		if _, err := conn.Exec(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func requireNames(t *testing.T, cm *ClientManager, want ...string) {
	t.Helper()
	if got := cm.ListDatabaseNames(); !slices.Equal(got, want) {
		t.Fatalf("connections = %q, want %q", got, want)
	}
}

func TestDiscovery_FollowsServer(t *testing.T) {
	entry, exec := discoveryServer(t)
	for _, name := range []string{"discovery_app_a", "discovery_app_b", "discovery_app_tpl", "discovery_other"} {
		exec("DROP DATABASE IF EXISTS " + name)
		t.Cleanup(func() {
			exec("ALTER DATABASE " + name + " IS_TEMPLATE false")
			exec("DROP DATABASE " + name + " WITH (FORCE)")
		})
	}
	exec("CREATE DATABASE discovery_app_a")
	exec("CREATE DATABASE discovery_other")
	exec("CREATE DATABASE discovery_app_tpl IS_TEMPLATE true")

	entry.PoolMaxConns = 2
	entry.Database = "" // searched through postgres
	static := *testDBConfig(t)
	databases := []config.NamedDatabaseConfig{entry, static}
	cm := NewClientManager(StaticDatabases(databases))
	t.Cleanup(func() { cm.CloseAll() })
	d := NewDiscovery(cm, databases)

	d.Refresh(t.Context())
	requireNames(t, cm, "apps/discovery_app_a", "testdb")

	// The connection reaches the database it is named after
	client, err := cm.GetClientForDatabase("token", "apps/discovery_app_a")
	if err != nil {
		t.Fatalf("GetClientForDatabase: %v", err)
	}
	var current string
	if err := client.GetPool().QueryRow(t.Context(), "SELECT current_database()").Scan(&current); err != nil {
		t.Fatalf("SELECT current_database(): %v", err)
	}
	if current != "discovery_app_a" {
		t.Errorf("current_database() = %q, want discovery_app_a", current)
	}
	if got := client.GetPool().Config().MaxConns; got != 2 {
		t.Errorf("MaxConns = %d, want the template's 2", got)
	}

	// A new database appears, and the open connection survives it
	exec("CREATE DATABASE discovery_app_b")
	d.Refresh(t.Context())
	requireNames(t, cm, "apps/discovery_app_a", "apps/discovery_app_b", "testdb")
	if client.IsClosed() {
		t.Error("refresh closed the connection to a database that is still there")
	}

	// A dropped database goes away
	exec("DROP DATABASE discovery_app_b")
	d.Refresh(t.Context())
	requireNames(t, cm, "apps/discovery_app_a", "testdb")
	exec("CREATE DATABASE discovery_app_b") // for the cleanup
}

func TestDiscovery_KeepsDatabasesWhenServerFails(t *testing.T) {
	entry := config.NamedDatabaseConfig{
		Name: "apps", Host: "127.0.0.1", Port: 1, Database: "postgres",
		User: "nobody", SSLMode: "disable", DatabasePattern: "app_*",
	}
	databases := []config.NamedDatabaseConfig{entry}
	cm := NewClientManager(StaticDatabases(databases))
	d := NewDiscovery(cm, databases)
	d.found = map[string][]string{"apps": {"app_a", "app_b"}}
	d.apply()

	d.Refresh(t.Context())
	requireNames(t, cm, "apps/app_a", "apps/app_b")

	// Not those that a narrower pattern no longer covers
	entry.DatabasePattern = "app_a*"
	d.SetDatabases(t.Context(), []config.NamedDatabaseConfig{entry})
	requireNames(t, cm, "apps/app_a")
}

func TestDiscovery_ReloadAppliesChangedSettings(t *testing.T) {
	static := config.NamedDatabaseConfig{Name: "one", Host: "127.0.0.1", User: "before"}
	cm := NewClientManager([]config.NamedDatabaseConfig{static})
	d := NewDiscovery(cm, []config.NamedDatabaseConfig{static})

	static.User = "after"
	d.SetDatabases(t.Context(), []config.NamedDatabaseConfig{static})
	requireNames(t, cm, "one")
	if got := cm.GetDatabaseConfig("one").User; got != "after" {
		t.Errorf("User = %q, want after", got)
	}
}

// silentServer accepts connections and never answers. The channel receives one
// value per connection accepted.
func silentServer(t *testing.T) (port int, accepted <-chan struct{}) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	connections := make(chan struct{}, 16)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
			connections <- struct{}{}
		}
	}()
	return listener.Addr().(*net.TCPAddr).Port, connections
}

func TestGetClientForDatabase_SlowServerDoesNotBlockOthers(t *testing.T) {
	port, accepted := silentServer(t)
	cm := NewClientManager([]config.NamedDatabaseConfig{{
		Name: "slow", Host: "127.0.0.1", Port: port, Database: "db",
		User: "nobody", SSLMode: "disable", ConnectTimeout: "3s",
	}})

	connected := make(chan error, 1)
	go func() {
		_, err := cm.GetClientForDatabase("token", "slow")
		connected <- err
	}()
	<-accepted

	listed := make(chan struct{})
	go func() {
		cm.UpdateDatabaseConfigs(cm.GetDatabaseConfigs())
		close(listed)
	}()
	select {
	case <-listed:
	case <-connected:
		t.Fatal("the manager was locked until the connection attempt ended")
	}
	if err := <-connected; err == nil {
		t.Error("connecting to a silent server succeeded")
	}
}

func TestGetClientForDatabase_ConcurrentCallsShareClient(t *testing.T) {
	entry, _ := discoveryServer(t)
	entry.DatabasePattern = ""
	cm := NewClientManager([]config.NamedDatabaseConfig{entry})
	t.Cleanup(func() { cm.CloseAll() })

	clients := make(chan *Client, 8)
	for range cap(clients) {
		go func() {
			client, err := cm.GetClientForDatabase("token", "apps")
			if err != nil {
				t.Errorf("GetClientForDatabase: %v", err)
			}
			clients <- client
		}()
	}
	first := <-clients
	for range cap(clients) - 1 {
		if client := <-clients; client != first {
			t.Error("concurrent calls got different clients")
		}
	}
	if first == nil || first.IsClosed() {
		t.Error("the shared client is closed")
	}
}
