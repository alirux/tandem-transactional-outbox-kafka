package conformance

import (
	"errors"
	"net"
	"slices"
	"strings"
	"testing"

	"tandem.codingful.com/sdks/go/tandem"
)

const storedCount = "SELECT value FROM tandem_meta WHERE key = 'bucket_count'"

func TestTheFirstWriterStoresTheBucketCount(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		d.writer()
		if got := d.texts(d, storedCount); !slices.Equal(got, []string{"256"}) {
			d.Errorf("stored %q by default, want 256", got)
		}
		d.writer(tandem.WithBucketCount(tandem.MaxBucketCount))
		if got := d.texts(d, storedCount); !slices.Equal(got, []string{"32767"}) {
			d.Errorf("stored %q, want 32767", got)
		}
	})
}

func TestAWriterIsBuiltOnlyWithTheStoredBucketCount(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		for _, tt := range []struct {
			stored   string
			accepted bool
		}{
			{"100", true}, {" 100 ", true}, {"\t100\n", true},
			{"256", false}, {"many", false}, {"100.0", false}, {"", false},
		} {
			d.exec("DELETE FROM tandem_meta")
			d.exec("INSERT INTO tandem_meta (key, value) VALUES ('bucket_count', $1)", tt.stored)
			outbox, err := tandem.NewWriter(d.Context(), d.DB, tandem.WithBucketCount(100))

			var refused *tandem.ConfigurationError
			switch {
			case tt.accepted && err != nil:
				d.Errorf("stored %q: %v", tt.stored, err)
			case tt.accepted:
			case !errors.As(err, &refused) || !errors.Is(err, tandem.ErrConfiguration) || outbox != nil:
				d.Errorf("stored %q: got %v, want a configuration error", tt.stored, err)
			case refused.Configured != 100 || refused.Stored != tt.stored || !strings.Contains(err.Error(), "configured:100"):
				d.Errorf("stored %q: %v does not name the two counts", tt.stored, err)
			}
			if got := d.texts(d, storedCount); !slices.Equal(got, []string{tt.stored}) {
				d.Errorf("stored %q became %q", tt.stored, got)
			}
		}
	})
}

func TestABucketCountOutOfRangeIsNeverStored(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		d.exec("DELETE FROM tandem_meta")
		for _, count := range []int{-1, 0, tandem.MaxBucketCount + 1} {
			if _, err := tandem.NewWriter(d.Context(), d.DB, tandem.WithBucketCount(count)); !errors.Is(err, tandem.ErrConfiguration) {
				d.Errorf("%d: got %v, want a configuration error", count, err)
			}
		}
		if got := d.texts(d, storedCount); len(got) != 0 {
			d.Errorf("stored %q", got)
		}
	})
}

func TestOfTwoWritersStoringDifferentBucketCountsAtOnceOneFails(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		d.exec("DELETE FROM tandem_meta")
		// This lock lets both writers read that there is no count, and holds both at the insert.
		gate := d.begin()
		if _, err := gate.ExecContext(d.Context(), "LOCK TABLE tandem_meta IN SHARE MODE"); err != nil {
			d.Fatal(err)
		}
		failures := make(chan error, 2)
		for _, count := range []int{100, 256} {
			pool := d.another()
			go func() {
				_, err := tandem.NewWriter(d.Context(), pool.DB, tandem.WithBucketCount(count))
				failures <- err
			}()
		}
		d.eventually("both writers wait to store their count", func() bool {
			return len(d.texts(d, "SELECT pid::text FROM pg_locks WHERE relation = 'tandem_meta'::regclass AND NOT granted")) == 2
		})
		d.commit(gate)

		var failed []error
		for range 2 {
			if err := <-failures; err != nil {
				failed = append(failed, err)
			}
		}
		var refused *tandem.ConfigurationError
		if len(failed) != 1 || !errors.As(failed[0], &refused) {
			d.Fatalf("failures %v, want one", failed)
		}
		if refused.Configured+atoi(refused.Stored) != 356 || refused.Stored != d.texts(d, storedCount)[0] {
			d.Errorf("%v does not name the two counts", refused)
		}
	})
}

func atoi(s string) int {
	return map[string]int{"100": 100, "256": 256}[s]
}

func TestABucketCountThatCannotBeStoredFailsTheWriter(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		d.exec("DELETE FROM tandem_meta")
		d.exec("CREATE RULE ignore_inserts AS ON INSERT TO tandem_meta DO INSTEAD NOTHING")
		defer d.exec("DROP RULE ignore_inserts ON tandem_meta")
		if _, err := tandem.NewWriter(d.Context(), d.DB); !errors.Is(err, tandem.ErrConfiguration) {
			d.Errorf("got %v, want a configuration error", err)
		}
	})
}

func TestAWriterIsNotBuiltWhenTheCheckCannotRun(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		withoutTables := open(d.T, d.driver, withParameters(d.url, "search_path=pg_catalog"))
		_, err := tandem.NewWriter(d.Context(), withoutTables.DB)
		var fromDriver interface{ SQLState() string }
		if !errors.Is(err, tandem.ErrConfiguration) || !errors.As(err, &fromDriver) || fromDriver.SQLState() != "42P01" {
			d.Errorf("without the table: got %v, want a configuration error with the driver's", err)
		} else if !strings.Contains(err.Error(), "sqlState:42P01") || strings.Contains(err.Error(), "does not exist") {
			d.Errorf("without the table: %v, want the state and not the driver's text", err)
		}

		// A port just released: nothing answers there.
		closed, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			d.Fatal(err)
		}
		address := closed.Addr().String()
		closed.Close()
		unreachable := open(d.T, d.driver, "postgres://tandem:tandem@"+address+"/tandem?sslmode=disable")
		_, err = tandem.NewWriter(d.Context(), unreachable.DB)
		var refused *net.OpError
		if !errors.Is(err, tandem.ErrConfiguration) || !errors.As(err, &refused) {
			d.Errorf("without the database: got %v, want a configuration error with the driver's", err)
		}
	})
}

func TestAWriterThatWasNotBuiltWritesNothing(t *testing.T) {
	onEveryDatabase(t, func(d *database) {
		tx := d.begin()
		if err := new(tandem.Writer).Insert(d.Context(), tx, message("order-7")); !errors.Is(err, tandem.ErrConfiguration) {
			d.Errorf("got %v, want a configuration error", err)
		}
		if got := d.texts(tx, "SELECT aggregate_id FROM tandem_outbox"); len(got) != 0 {
			d.Errorf("stored %q", got)
		}
	})
}
