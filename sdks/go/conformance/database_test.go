package conformance

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/xml"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/lib/pq"

	"tandem.codingful.com/sdks/go/tandem"
)

// floorVersion is the last file of the changelog that the oldest schema the SDK writes to has.
const floorVersion = "v6-drop-managed-seq.sql"

var drivers = []struct{ name, driver, parameter string }{
	{"pgx", "pgx", ""},
	{"pgx simple protocol", "pgx", "default_query_exec_mode=simple_protocol"},
	{"pq", "postgres", ""},
}

// database is a schema of the test database, reached through one of the supported drivers.
type database struct {
	*testing.T
	*sql.DB
	driver string
	url    string
}

// onEveryDatabase runs a test on the current schema and on the floor's, with each driver. Tests do not run in
// parallel: advisory locks and notifications belong to the database, not to the schema.
func onEveryDatabase(t *testing.T, test func(d *database)) {
	t.Helper()
	server := requiredURL(t, "TANDEM_TEST_POSTGRES_URL")
	for _, schema := range []struct {
		name  string
		files []string
	}{
		{"current schema", []string{filepath.Join(repositoryRoot(t), "schema", "postgres", "tandem-baseline.sql")}},
		{"floor schema", changelogUpTo(t, floorVersion)},
	} {
		t.Run(schema.name, func(t *testing.T) {
			name := createSchema(t, server, schema.files)
			for _, d := range drivers {
				t.Run(d.name, func(t *testing.T) {
					db := open(t, d.driver, withParameters(server, "search_path="+name, d.parameter))
					db.exec("DELETE FROM tandem_outbox")
					test(db)
				})
			}
		})
	}
}

func open(t *testing.T, driver, url string) *database {
	t.Helper()
	db, err := sql.Open(driver, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return &database{t, db, driver, url}
}

// another opens a second pool on the same schema, as another process would.
func (d *database) another() *database {
	d.Helper()
	return open(d.T, d.driver, d.url)
}

func requiredURL(t *testing.T, variable string) string {
	t.Helper()
	value := os.Getenv(variable)
	if value == "" {
		if os.Getenv("TANDEM_VECTORS_REQUIRED") == "1" {
			t.Fatalf("%s is not set", variable)
		}
		t.Skipf("%s is not set", variable)
	}
	return value
}

func withParameters(base string, parameters ...string) string {
	u, err := url.Parse(base)
	if err != nil {
		panic(err)
	}
	query := u.Query()
	for _, p := range parameters {
		if name, value, ok := strings.Cut(p, "="); ok {
			query.Set(name, value)
		}
	}
	u.RawQuery = query.Encode()
	return u.String()
}

// createSchema creates a schema of its own for the test, with a business table beside Tandem's.
func createSchema(t *testing.T, server string, files []string) string {
	t.Helper()
	name := "sdk_go_" + strings.ToLower(rand.Text()[:12])
	db := connect(t, server)
	run := func(sql string) {
		// Without arguments a text may hold many statements.
		if _, err := db.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE SCHEMA " + name)
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	run("SET search_path = " + name)
	for _, file := range files {
		text, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		run(string(text))
	}
	run("CREATE TABLE business (id text PRIMARY KEY)")
	return name
}

func connect(t *testing.T, url string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

// changelogUpTo returns the files of the master changelog, in its order, up to the one given.
func changelogUpTo(t *testing.T, last string) []string {
	t.Helper()
	dir := filepath.Join(repositoryRoot(t), "schema", "postgres", "changelog")
	text, err := os.ReadFile(filepath.Join(dir, "db.changelog-master.xml"))
	if err != nil {
		t.Fatal(err)
	}
	var changelog struct {
		Include []struct {
			File string `xml:"file,attr"`
		} `xml:"include"`
	}
	if err := xml.Unmarshal(text, &changelog); err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, include := range changelog.Include {
		files = append(files, filepath.Join(dir, include.File))
		if include.File == last {
			return files
		}
	}
	t.Fatalf("the changelog has no %s", last)
	return nil
}

// writer builds a writer as on a database that has no bucket count yet.
func (d *database) writer(opts ...tandem.Option) *tandem.Writer {
	d.Helper()
	d.exec("DELETE FROM tandem_meta")
	w, err := tandem.NewWriter(d.Context(), d.DB, opts...)
	if err != nil {
		d.Fatal(err)
	}
	return w
}

// begin starts a transaction that is rolled back at the end of the test, unless it has ended before.
func (d *database) begin() *sql.Tx {
	d.Helper()
	tx, err := d.BeginTx(context.Background(), nil)
	if err != nil {
		d.Fatal(err)
	}
	// The error says that it has ended, or that a deadline has closed its connection.
	d.Cleanup(func() { tx.Rollback() })
	return tx
}

func (d *database) commit(tx *sql.Tx) {
	d.Helper()
	if err := tx.Commit(); err != nil {
		d.Fatal(err)
	}
}

func (d *database) rollback(tx *sql.Tx) {
	d.Helper()
	if err := tx.Rollback(); err != nil {
		d.Fatal(err)
	}
}

func (d *database) exec(query string, args ...any) {
	d.Helper()
	if _, err := d.ExecContext(d.Context(), query, args...); err != nil {
		d.Fatal(err)
	}
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// texts returns the one column of a query, as text.
func (d *database) texts(q queryer, query string, args ...any) []string {
	d.Helper()
	rows, err := q.QueryContext(d.Context(), query, args...)
	if err != nil {
		d.Fatal(err)
	}
	defer rows.Close()
	texts := []string{}
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			d.Fatal(err)
		}
		texts = append(texts, text)
	}
	if err := rows.Err(); err != nil {
		d.Fatal(err)
	}
	return texts
}

// eventually waits for something another connection does.
func (d *database) eventually(what string, condition func() bool) {
	d.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if condition() {
			return
		}
	}
	d.Fatalf("never happened: %s", what)
}

func message(aggregateID string) tandem.Message {
	return tandem.Message{
		AggregateID: aggregateID, AggregateType: "Order", Seq: tandem.Unsequenced(), Payload: []byte(`{"total": 10}`),
	}
}

func locked(aggregateID string) tandem.Message {
	m := message(aggregateID)
	m.LockedWrite = true
	return m
}

// unique returns an identifier no other test uses.
func unique(prefix string) string {
	return fmt.Sprintf("%s-%s", prefix, rand.Text())
}
