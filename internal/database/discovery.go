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
	"fmt"
	"os"
	"path"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"pgedge-postgres-mcp/internal/config"
)

const (
	// discoveryInterval is how often servers with a database_pattern are
	// asked for their databases.
	discoveryInterval = time.Minute

	// discoveryTimeout bounds one server's answer, so that an unreachable
	// server cannot hold up startup, a reload or the other servers.
	discoveryTimeout = 10 * time.Second
)

// Discovery keeps a ClientManager's databases in step with the servers whose
// entries set database_pattern. Each such entry is a template: every database
// on its server that matches the pattern gets a connection of its own, named
// "<entry name>/<database>", with the entry's other settings.
type Discovery struct {
	manager *ClientManager

	mu        sync.Mutex
	databases []config.NamedDatabaseConfig // as configured, templates included
	found     map[string][]string          // entry name -> matching databases
	applied   []string                     // connection names last given to the manager
}

// NewDiscovery creates a Discovery for the configured databases. Call Refresh
// to run the first search.
func NewDiscovery(manager *ClientManager, databases []config.NamedDatabaseConfig) *Discovery {
	d := &Discovery{
		manager:   manager,
		databases: databases,
		found:     make(map[string][]string),
	}
	d.applied = connectionNames(StaticDatabases(databases))
	return d
}

// StaticDatabases returns the entries that name one database, leaving out the
// database_pattern templates.
func StaticDatabases(databases []config.NamedDatabaseConfig) []config.NamedDatabaseConfig {
	static := make([]config.NamedDatabaseConfig, 0, len(databases))
	for i := range databases {
		if databases[i].DatabasePattern == "" {
			static = append(static, databases[i])
		}
	}
	return static
}

// SetDatabases replaces the configured databases after a reload. The manager
// is always updated: settings may have changed while the names did not.
func (d *Discovery) SetDatabases(ctx context.Context, databases []config.NamedDatabaseConfig) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.databases = databases
	d.search(ctx)
	d.apply()
}

// Refresh searches the servers and updates the manager if a matching database
// appeared or disappeared.
func (d *Discovery) Refresh(ctx context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.search(ctx)
	if !slices.Equal(d.applied, connectionNames(d.expand())) {
		d.apply()
	}
}

// Run refreshes until the context is canceled. It keeps going without templates
// too, where a search costs nothing, because a reload may add one.
func (d *Discovery) Run(ctx context.Context) {
	ticker := time.NewTicker(discoveryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.Refresh(ctx)
		}
	}
}

// search asks every template's server for its databases. A server that does not
// answer keeps the databases found before: a failed search is no evidence that
// they are gone, and dropping them would close connections in use.
func (d *Discovery) search(ctx context.Context) {
	found := make(map[string][]string)
	for i := range d.databases {
		entry := &d.databases[i]
		if entry.DatabasePattern == "" {
			continue
		}
		names, err := listDatabases(ctx, entry)
		if err != nil {
			fmt.Fprintf(os.Stderr, "WARNING: Failed to list databases for '%s': %v\n", entry.Name, err)
			names = d.found[entry.Name]
		}
		// Those kept are matched again too: a reload may have narrowed the pattern
		for _, name := range names {
			if matched, _ := path.Match(entry.DatabasePattern, name); matched { //nolint:errcheck // checked by Validate
				found[entry.Name] = append(found[entry.Name], name)
			}
		}
	}
	d.found = found
}

// expand returns the configured databases with every template replaced by the
// databases found for it.
func (d *Discovery) expand() []config.NamedDatabaseConfig {
	expanded := make([]config.NamedDatabaseConfig, 0, len(d.databases))
	for i := range d.databases {
		entry := d.databases[i]
		if entry.DatabasePattern == "" {
			expanded = append(expanded, entry)
			continue
		}
		for _, name := range d.found[entry.Name] {
			db := entry
			db.Name = entry.Name + "/" + name
			db.Database = name
			db.DatabasePattern = ""
			expanded = append(expanded, db)
		}
	}
	return expanded
}

// apply hands the expanded databases to the manager.
func (d *Discovery) apply() {
	expanded := d.expand()
	d.manager.UpdateDatabaseConfigs(expanded)
	d.applied = connectionNames(expanded)
}

func connectionNames(databases []config.NamedDatabaseConfig) []string {
	names := make([]string, len(databases))
	for i := range databases {
		names[i] = databases[i].Name
	}
	return names
}

// listDatabases lists the databases on the entry's server that its user may
// connect to. It connects to the entry's own database, and does not keep the
// connection.
func listDatabases(ctx context.Context, entry *config.NamedDatabaseConfig) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, discoveryTimeout)
	defer cancel()

	target := *entry
	if target.Database == "" {
		target.Database = "postgres"
	}
	conn, err := pgx.Connect(ctx, target.BuildConnectionString())
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck // nothing to do about a failed close

	rows, err := conn.Query(ctx, `
		SELECT datname
		FROM pg_database
		WHERE datallowconn
		  AND NOT datistemplate
		  AND has_database_privilege(oid, 'CONNECT')
		ORDER BY datname`)
	if err != nil {
		return nil, fmt.Errorf("failed to query pg_database: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to read pg_database: %w", err)
	}
	return names, nil
}
