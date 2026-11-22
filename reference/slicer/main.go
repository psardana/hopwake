// Command slicer stands in for a scheduled job that aggregates stored
// readings per key and window, such as daily energy totals per asset. It
// reads rows (key, message type, time, data as JSON) from a Postgres table,
// works out how much each cumulative counter grew per key and window, writes
// that to another table, and marks each output with Hopwake's hook: which
// key and window, how many readings went in and whose.
//
// Like a job triggered by writes, it makes a window only for keys that have
// rows in it, and makes it again when late rows change it; each new version
// is marked again, and the newest mark counts.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/psardana/hopwake/pkg/hook"
)

var ident = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func main() {
	db := flag.String("db", env("SLICER_DB", "postgres://localhost:5432/series"), "Postgres URL")
	table := flag.String("table", "series", "table of stored readings: key, message_type, time, data")
	msgType := flag.String("type", "", "only rows of this message type")
	counters := flag.String("counters", "", "comma-separated cumulative counters in data, e.g. houseConsumptionKwh")
	window := flag.Duration("window", 24*time.Hour, "window length; 24h windows are calendar days in -zone")
	zone := flag.String("zone", "UTC", "time zone of calendar days")
	grace := flag.Duration("grace", 10*time.Minute, "how long after a window ends it is first made")
	recheck := flag.Int("recheck", 3, "how many past windows to look at again for late rows")
	every := flag.Duration("every", 30*time.Second, "how often to look")
	out := flag.String("out", "daily_slices", "table the outputs go to")
	hopName := flag.String("hop", "hook:daily.slice", "the hop name outputs are marked with")
	inputHop := flag.String("input-hop", "hook:series.stored", "the hop the inputs were stored at")
	aliasKind := flag.String("alias-kind", "", "the key is this kind of alias of a device, e.g. assetId")
	op := flag.String("op", "delta", "the operator, as marked")
	flag.Parse()

	names := strings.Split(*counters, ",")
	for _, n := range append([]string{*table, *out}, names...) {
		if !ident.MatchString(n) {
			log.Fatalf("%q is not a plain name", n)
		}
	}
	loc, err := time.LoadLocation(*zone)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, *db)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	for {
		_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			key text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
			inputs int NOT NULL, data jsonb NOT NULL, made_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (key, window_start))`, *out))
		if err == nil {
			break
		}
		log.Printf("waiting for the database: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	hk, err := hook.New(ctx, hook.Config{Hop: *hopName})
	if err != nil {
		log.Fatal(err)
	}
	defer hk.Close(context.Background())

	j := &job{pool: pool, hook: hk, table: *table, out: *out, msgType: *msgType, counters: names, window: *window, loc: loc,
		grace: *grace, recheck: *recheck, inputHop: *inputHop, aliasKind: *aliasKind, op: *op, made: map[string]int{}}
	log.Printf("slicing %s into %s windows of %s (grace %s), marking %s", *table, *out, *window, *grace, *hopName)
	tick := time.NewTicker(*every)
	defer tick.Stop()
	for {
		if err := j.run(ctx, time.Now()); err != nil {
			log.Print(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type job struct {
	pool                    *pgxpool.Pool
	hook                    *hook.Hook
	table, out, msgType     string
	counters                []string
	window                  time.Duration
	loc                     *time.Location
	grace                   time.Duration
	recheck                 int
	inputHop, aliasKind, op string
	made                    map[string]int // key and window start → inputs it was made from
}

// start is the beginning of the window holding t.
func (j *job) start(t time.Time) time.Time {
	if j.window == 24*time.Hour {
		y, m, d := t.In(j.loc).Date()
		return time.Date(y, m, d, 0, 0, 0, 0, j.loc)
	}
	return t.Truncate(j.window)
}

func (j *job) next(start time.Time) time.Time {
	if j.window == 24*time.Hour {
		return start.AddDate(0, 0, 1)
	}
	return start.Add(j.window)
}

// run makes every closed window of the last few that is new or has changed.
func (j *job) run(ctx context.Context, now time.Time) error {
	last := j.start(now.Add(-j.grace))
	from := last
	for i := 0; i < j.recheck; i++ {
		from = j.start(from.Add(-time.Nanosecond))
	}
	for s := from; s.Before(last); s = j.next(s) {
		if err := j.slice(ctx, s, j.next(s)); err != nil {
			return err
		}
	}
	return nil
}

func (j *job) slice(ctx context.Context, start, end time.Time) error {
	cols := make([]string, len(j.counters))
	for i, c := range j.counters {
		cols[i] = fmt.Sprintf(`coalesce(max((data->>'%s')::float8) - min((data->>'%s')::float8), 0)`, c, c)
	}
	q := fmt.Sprintf(`SELECT key, count(*), %s FROM %s WHERE time >= $1 AND time < $2`, strings.Join(cols, ", "), j.table)
	args := []any{start, end}
	if j.msgType != "" {
		q += ` AND message_type = $3`
		args = append(args, j.msgType)
	}
	rows, err := j.pool.Query(ctx, q+` GROUP BY key`, args...)
	if err != nil {
		return err
	}
	type slice struct {
		key    string
		inputs int
		values map[string]float64
	}
	var made []slice
	for rows.Next() {
		var sl slice
		vals := make([]float64, len(j.counters))
		dest := []any{&sl.key, &sl.inputs}
		for i := range vals {
			dest = append(dest, &vals[i])
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return err
		}
		sl.values = map[string]float64{}
		for i, c := range j.counters {
			sl.values[c] = float64(int64(vals[i]*1000+0.5)) / 1000
		}
		if j.made[sl.key+" "+start.String()] == sl.inputs {
			continue // made already, from the same readings
		}
		made = append(made, sl)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, sl := range made {
		data, _ := json.Marshal(sl.values)
		if _, err := j.pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (key, window_start, window_end, inputs, data) VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (key, window_start) DO UPDATE SET inputs = excluded.inputs, data = excluded.data, made_at = now()`, j.out),
			sl.key, start, end, sl.inputs, data); err != nil {
			return err
		}
		dev := sl.key
		if j.aliasKind != "" {
			dev = j.aliasKind + ":" + sl.key
		}
		again := j.made[sl.key+" "+start.String()] > 0
		j.made[sl.key+" "+start.String()] = sl.inputs
		_ = j.hook.MarkWindow(ctx, hook.Window{Op: j.op, Key: sl.key, Start: start, End: end, InputHop: j.inputHop,
			Inputs: sl.inputs, Devices: []string{dev}, Output: string(data)})
		if again {
			log.Printf("%s %s made again from %d readings", sl.key, start.Format(time.RFC3339), sl.inputs)
		}
	}
	return nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
