package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/Azure/azure-kusto-go/azkustodata"
	"github.com/Azure/azure-kusto-go/azkustodata/kql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/microsoft/go-mssqldb"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/psardana/hopwake/internal/journey"
)

// storeReader asks a store which readings arrived, read-only: for stores
// that take readings by themselves, such as Azure Data Explorer pulling from
// Event Hubs through its own data connection, where no hook fits and no
// consumer group can be followed. Every so often it asks for the window of
// arrival time since the last one, ending a little in the past so rows still
// being written are counted next time, and hands each row on as a reading
// that reached the store.
type storeReader struct {
	src  journey.Source
	ask  func(ctx context.Context, from, to time.Time) ([]map[string]any, error)
	emit func(src journey.Source, row map[string]any, at time.Time)
	up   *atomic.Bool
}

// newStoreReader connects to a store source's store; the connection string
// comes from the environment variable the rules name.
func newStoreReader(src journey.Source, emit func(journey.Source, map[string]any, time.Time), up *atomic.Bool) (*storeReader, error) {
	st := src.Store
	dsn := os.Getenv(st.DSNEnv)
	if dsn == "" {
		return nil, fmt.Errorf("%s: %s is empty; it holds the store's read-only connection string", src.HopName(), st.DSNEnv)
	}
	r := &storeReader{src: src, emit: emit, up: up}
	switch st.Driver {
	case "postgres", "sqlserver":
		driver, from, to := "pgx", "$1", "$2"
		if st.Driver == "sqlserver" {
			driver, from, to = "sqlserver", "@from", "@to"
		}
		db, err := sql.Open(driver, dsn)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(2)
		q := strings.NewReplacer("{from}", from, "{to}", to).Replace(st.Query)
		r.ask = func(ctx context.Context, f, t time.Time) ([]map[string]any, error) {
			args := []any{f, t}
			if st.Driver == "sqlserver" {
				args = []any{sql.Named("from", f), sql.Named("to", t)}
			}
			rows, err := db.QueryContext(ctx, q, args...)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			cols, err := rows.Columns()
			if err != nil {
				return nil, err
			}
			var out []map[string]any
			for rows.Next() {
				vals := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					return nil, err
				}
				row := map[string]any{}
				for i, c := range cols {
					row[c] = vals[i]
				}
				out = append(out, row)
			}
			return out, rows.Err()
		}
	case "adx":
		kcsb := azkustodata.NewConnectionStringBuilder(dsn)
		// The local emulator (http://) takes no sign-in, and the client
		// refuses to send a token over plain http.
		// Otherwise the connection string's own sign-in, or Azure's usual
		// credentials (workload identity, managed identity, the Azure CLI).
		if !strings.HasPrefix(strings.ToLower(kcsb.DataSource), "http://") && kcsb.ApplicationClientId == "" && kcsb.AadUserID == "" && kcsb.UserToken == "" && kcsb.ApplicationToken == "" {
			kcsb = kcsb.WithDefaultAzureCredential()
		}
		client, err := azkustodata.New(kcsb)
		if err != nil {
			return nil, err
		}
		// The client declares the parameters itself (declare query_parameters).
		q := strings.NewReplacer("{from}", "_from", "{to}", "_to").Replace(st.Query)
		r.ask = func(ctx context.Context, f, t time.Time) ([]map[string]any, error) {
			ds, err := client.Query(ctx, st.Database, kql.New("").AddUnsafe(q),
				azkustodata.QueryParameters(kql.NewParameters().AddDateTime("_from", f).AddDateTime("_to", t)))
			if err != nil {
				return nil, err
			}
			tables := ds.Tables()
			if len(tables) == 0 {
				return nil, nil
			}
			var out []map[string]any
			for _, row := range tables[0].Rows() {
				m := map[string]any{}
				for i, c := range row.Columns() {
					m[c.Name()] = row.Values()[i].GetValue()
				}
				out = append(out, m)
			}
			return out, nil
		}
	case "bigquery":
		bq, err := parseBigQueryDSN(dsn)
		if err != nil {
			return nil, fmt.Errorf("%s: %s: %w", src.HopName(), st.DSNEnv, err)
		}
		// The emulator (an http:// endpoint) takes no sign-in. Otherwise
		// Google's usual credentials: GKE's workload identity, a service
		// account's key in GOOGLE_APPLICATION_CREDENTIALS, or gcloud's.
		var opts []option.ClientOption
		if bq.endpoint != "" {
			opts = append(opts, option.WithEndpoint(bq.endpoint))
			if strings.HasPrefix(bq.endpoint, "http://") {
				opts = append(opts, option.WithoutAuthentication())
			}
		}
		client, err := bigquery.NewClient(context.Background(), bq.project, opts...)
		if err != nil {
			return nil, err
		}
		if bq.location != "" {
			client.Location = bq.location
		}
		q := strings.NewReplacer("{from}", "@from", "{to}", "@to").Replace(st.Query)
		r.ask = func(ctx context.Context, f, t time.Time) ([]map[string]any, error) {
			query := client.Query(q)
			query.Parameters = []bigquery.QueryParameter{{Name: "from", Value: f.UTC()}, {Name: "to", Value: t.UTC()}}
			it, err := query.Read(ctx)
			if err != nil {
				return nil, err
			}
			var out []map[string]any
			for {
				var row map[string]bigquery.Value
				err := it.Next(&row)
				if err == iterator.Done {
					return out, nil
				}
				if err != nil {
					return nil, err
				}
				m := make(map[string]any, len(row))
				for k, v := range row {
					m[k] = v
				}
				out = append(out, m)
			}
		}
	}
	return r, nil
}

// bigQueryDSN is a BigQuery store's connection string: a project ID, or
// key=value pairs separated by semicolons: project, location (the dataset's,
// such as europe-west3) and endpoint (the emulator's, such as
// http://bigquery:9050/bigquery/v2/).
type bigQueryDSN struct{ project, location, endpoint string }

func parseBigQueryDSN(s string) (bigQueryDSN, error) {
	var d bigQueryDSN
	if !strings.Contains(s, "=") {
		d.project = strings.TrimSpace(s)
		return d, nil
	}
	for _, kv := range strings.Split(s, ";") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok {
			if strings.TrimSpace(kv) == "" {
				continue
			}
			return d, fmt.Errorf("%q is not key=value", kv)
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "project":
			d.project = strings.TrimSpace(v)
		case "location":
			d.location = strings.TrimSpace(v)
		case "endpoint":
			d.endpoint = strings.TrimSpace(v)
		default:
			return d, fmt.Errorf("unknown key %q: project, location or endpoint", k)
		}
	}
	if d.project == "" {
		return d, fmt.Errorf("no project")
	}
	return d, nil
}

func (r *storeReader) run(ctx context.Context) {
	every, lag := r.src.Store.Interval()
	to := time.Now().Add(-lag)
	t := time.NewTicker(every)
	defer t.Stop()
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		next := time.Now().Add(-lag)
		qctx, cancel := context.WithTimeout(ctx, every)
		rows, err := r.ask(qctx, to, next)
		cancel()
		if err != nil {
			r.up.Store(false)
			if !failing && ctx.Err() == nil {
				log.Printf("%s: asking the store: %v; trying again", r.src.HopName(), err)
			}
			failing = true
			continue // the same window again, with what arrived since
		}
		if failing {
			log.Printf("%s: the store answers again", r.src.HopName())
		}
		failing = false
		r.up.Store(true)
		for _, row := range rows {
			at := next
			if v, ok := row["at"].(time.Time); ok {
				at = v
			} else if p, ok := row["at"].(*time.Time); ok && p != nil {
				at = *p
			}
			r.emit(r.src, fieldsOf(row), at)
		}
		to = next
	}
}

// fieldsOf turns a row's values into what a JSON reading would hold, so the
// source's rule reads them the same way: numbers as json.Number, times as
// RFC 3339 text.
func fieldsOf(row map[string]any) map[string]any {
	out := make(map[string]any, len(row))
	for k, v := range row {
		switch x := v.(type) {
		case *int64:
			v = derefNum(x != nil, func() string { return strconv.FormatInt(*x, 10) })
		case *int32:
			v = derefNum(x != nil, func() string { return strconv.FormatInt(int64(*x), 10) })
		case *float64:
			v = derefNum(x != nil, func() string { return strconv.FormatFloat(*x, 'f', -1, 64) })
		case *string:
			if x != nil {
				v = *x
			} else {
				v = nil
			}
		case *time.Time:
			if x != nil {
				v = x.UTC().Format(time.RFC3339Nano)
			} else {
				v = nil
			}
		case int64:
			v = json.Number(strconv.FormatInt(x, 10))
		case int32:
			v = json.Number(strconv.FormatInt(int64(x), 10))
		case float64:
			v = json.Number(strconv.FormatFloat(x, 'f', -1, 64))
		case []byte:
			v = string(x)
		case time.Time:
			v = x.UTC().Format(time.RFC3339Nano)
		}
		if v != nil {
			out[k] = v
		}
	}
	return out
}

func derefNum(ok bool, s func() string) any {
	if !ok {
		return nil
	}
	return json.Number(s())
}
