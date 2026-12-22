package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/project-eria/go-wot/auth"
	"github.com/project-eria/go-wot/auth/authz"
	"os"
	"time"

	"github.com/go-co-op/gocron/v2"

	eria "github.com/project-eria/eria-core"
	"github.com/project-eria/go-wot/dataSchema"
	"github.com/project-eria/go-wot/interaction"
	"github.com/project-eria/go-wot/producer"
	"github.com/project-eria/go-wot/thing"
	zlog "github.com/rs/zerolog/log"
)

var config = struct {
	// Heartbeat: every property is read and recorded at this interval, changed or not
	Heartbeat string `yaml:"heartbeat" default:"15m"`
	// KeepRawDays: raw samples older than this are deleted, the hourly summaries
	// stay; 0 keeps everything
	KeepRawDays int64          `yaml:"keepRawDays"`
	Series      []SeriesConfig `yaml:"series"`
}{}

// SeriesConfig declares a numeric property to record.
type SeriesConfig struct {
	Thing    string `yaml:"thing" required:"true"` // tag of a remoteThings entry
	Property string `yaml:"property" required:"true"`
	// Kind: "gauge" (temperature, power: charts show min/max/avg) or "counter"
	// (water or energy index: charts show the consumption between two points) or
	// "angle" (wind direction, degrees: charts show the circular mean)
	Kind string `yaml:"kind" default:"gauge"`
	// Deadband: a change smaller than this is not recorded
	Deadband float64 `yaml:"deadband"`
}

const (
	flushEvery       = 5 * time.Second
	catchUpEvery     = time.Minute
	rollupEvery      = 5 * time.Minute
	defaultMaxPoints = 500
	maxMaxPoints     = 2000
	maxQuerySeries   = 20
)

func main() {
	defer func() {
		zlog.Info().Msg("[main] Stopped")
	}()

	// (Config flags should be placed before Init)
	defaultDataPath := "history.db"
	if env, ok := os.LookupEnv("ERIA_DATA_PATH"); ok {
		defaultDataPath = env
	}
	dataPath := flag.String("data-path", defaultDataPath, "history database file path")

	eria.Init("ERIA History", &config)
	heartbeat, err := time.ParseDuration(config.Heartbeat)
	if err != nil || heartbeat <= 0 {
		zlog.Fatal().Str("heartbeat", config.Heartbeat).Msg("[main] invalid heartbeat duration")
	}
	for _, s := range config.Series {
		if s.Kind != "gauge" && s.Kind != "counter" && s.Kind != "angle" {
			zlog.Fatal().Str("thing", s.Thing).Str("property", s.Property).Str("kind", s.Kind).Msg("[main] series kind must be gauge, counter or angle")
		}
	}

	st, err := openStore(*dataPath)
	if err != nil {
		zlog.Fatal().Err(err).Str("file", *dataPath).Msg("[main] could not open the history database")
	}
	// Runs once eria.Start returns: the last samples are written before leaving
	defer func() {
		if err := st.close(); err != nil {
			zlog.Error().Err(err).Msg("[main] last samples lost")
		}
	}()

	eriaThing, _ := eria.Producer("").AddThing("", setThing())
	setHandlers(eriaThing, st)

	go func() {
		for range time.Tick(flushEvery) {
			if err := st.flush(); err != nil {
				zlog.Error().Err(err).Msg("[main:flush] samples kept for the next try")
			}
		}
	}()

	// The scheduler starts after the remote Things are connected (eria.Start)
	rec := newRecorder(st, config.Series)
	scheduler := eria.GetCronScheduler()
	scheduler.NewJob(
		gocron.DurationJob(heartbeat),
		gocron.NewTask(rec.heartbeat),
		gocron.WithTags("heartbeat", "main"),
		gocron.WithStartAt(gocron.WithStartImmediately()),
	)
	scheduler.NewJob(
		gocron.DurationJob(catchUpEvery),
		gocron.NewTask(rec.catchUp),
		gocron.WithTags("catchUp", "main"),
	)
	scheduler.NewJob(
		gocron.DurationJob(rollupEvery),
		gocron.NewTask(func() { summarize(st, time.Now().Unix()) }),
		gocron.WithTags("rollup", "main"),
	)

	eria.Start("")
}

// summarize refreshes the hourly table, then drops the raw samples past their age.
func summarize(st *store, now int64) {
	if err := st.flush(); err != nil {
		zlog.Error().Err(err).Msg("[main:summarize]")
		return
	}
	if err := st.rollup(now); err != nil {
		zlog.Error().Err(err).Msg("[main:summarize]")
		return
	}
	if config.KeepRawDays > 0 {
		if n, err := st.purge(rawFrom(now)); err != nil {
			zlog.Error().Err(err).Msg("[main:summarize]")
		} else if n > 0 {
			zlog.Info().Int64("deleted", n).Msg("[main:summarize] old raw samples deleted")
		}
	}
}

// rawFrom is the date before which raw samples are purged (0: never).
func rawFrom(now int64) int64 {
	if config.KeepRawDays <= 0 {
		return 0
	}
	return now - config.KeepRawDays*24*hour
}

func setThing() *thing.Thing {
	td, _ := eria.NewThingDescription(
		"eria:service:history",
		eria.AppVersion,
		"History",
		"History of the numeric values of the house (temperatures, water, electricity), for charts and analysis",
		[]string{},
	)

	seriesData, _ := dataSchema.NewArray()
	td.AddProperty(interaction.NewProperty(
		"series",
		"Series",
		"Recorded properties {thing, property, kind} the caller may read",
		seriesData,
		interaction.PropertyReadOnly(true),
		// Its value depends on the caller: never pushed to observers, an
		// eria-ui-server would pass on what its own token sees (H04)
		interaction.PropertyObservable(false),
	))

	queryInput, _ := dataSchema.NewObject()
	queryOutput, _ := dataSchema.NewArray()
	td.AddAction(interaction.NewAction(
		"query",
		"Query the history",
		"Gives the points of {series: [{thing, property}], from, to, maxPoints} (unix seconds), one {thing, property, kind, columns, points} per series; {thing, property, refused: true} for one the caller may not read",
		interaction.ActionInput(&queryInput),
		interaction.ActionOutput(&queryOutput),
		interaction.ActionSafe(), // a query: its calls journaled grouped
	))
	return td
}

func setHandlers(t producer.ExposedThing, st *store) {
	t.SetPropertyReadCallerHandler("series", func(caller producer.Caller, _ producer.ExposedThing, _ string, _ map[string]interface{}) (interface{}, error) {
		list, err := st.list()
		if err != nil {
			return nil, err
		}
		readable := readableBy(caller, false)
		shown := []Series{}
		for _, se := range list {
			if readable(se) {
				shown = append(shown, se)
			}
		}
		return shown, nil
	})

	t.SetActionCallerHandler("query", func(caller producer.Caller, value interface{}, _ map[string]interface{}) (interface{}, error) {
		now := time.Now().Unix()
		q, err := parseQuery(value, now)
		if err != nil {
			return nil, err
		}
		out, err := runQuery(st, q, rawFrom(now), eria.Location(), readableBy(caller, true))
		if err != nil {
			zlog.Error().Err(err).Msg("[main:query]")
		}
		return out, err
	})
}

type query struct {
	series              [][2]string // thing, property
	from, to, maxPoints int64
}

// SeriesHistory is the answer of "query" for one series: points are rows of
// columns. Refused: the caller may not read it, or nothing is recorded under
// that name (the same answer, so that a refusal tells nothing).
type SeriesHistory struct {
	Series
	Columns []string
	Points  [][]float64
	Refused bool
}

// MarshalJSON gives a readable series its columns and points, even none in
// the range ("points": []), and a refused one neither.
func (h SeriesHistory) MarshalJSON() ([]byte, error) {
	if h.Refused {
		return json.Marshal(struct {
			Series
			Refused bool `json:"refused"`
		}{h.Series, true})
	}
	return json.Marshal(struct {
		Series
		Columns []string    `json:"columns"`
		Points  [][]float64 `json:"points"`
	}{h.Series, h.Columns, h.Points})
}

// readableBy tells whether caller may read a series: what the Thing it comes
// from lets them read, decided in its place with its table (AUTH-DESIGN
// §2.11, type 3), with the rights of today for the whole past. A guard not
// active: no token checked, everything. A guarded call without a caller
// (internal): nothing. An app gets no series (v1: its token is for this
// Thing only, H01). journal: a refusal is journaled (guard.history).
func readableBy(caller producer.Caller, journal bool) func(Series) bool {
	g := eria.AuthGuard()
	switch {
	case caller.Unguarded:
		return func(Series) bool { return true }
	case caller.Token == "" || g == nil:
		return func(Series) bool { return false }
	}
	return func(se Series) bool {
		f := authz.Function{Kind: "property", Name: se.Property, Op: authz.Read}
		d := g.DecideFor(caller.Token, se.Thing, f)
		if d.Allow && d.Profile == auth.ProfileService {
			d = authz.Decision{Step: 3, Reason: "an app gets no series", Claims: d.Claims}
		}
		if !d.Allow && journal {
			g.LogDenied("guard.history", se.Thing, f, d)
		}
		return d.Allow
	}
}

// parseQuery checks the input of "query" and fills the defaults (to: now,
// maxPoints: 500).
func parseQuery(value interface{}, now int64) (query, error) {
	in, ok := value.(map[string]interface{})
	if !ok {
		return query{}, errors.New("an object is expected")
	}
	number := func(name string, def int64) int64 {
		if f, ok := in[name].(float64); ok {
			return int64(f)
		}
		return def
	}
	q := query{from: number("from", 0), to: number("to", now), maxPoints: number("maxPoints", defaultMaxPoints)}
	list, _ := in["series"].([]interface{})
	for _, item := range list {
		s, _ := item.(map[string]interface{})
		thing, _ := s["thing"].(string)
		property, _ := s["property"].(string)
		if thing == "" || property == "" {
			return q, errors.New("each series needs thing and property")
		}
		q.series = append(q.series, [2]string{thing, property})
	}
	switch {
	case len(q.series) == 0 || len(q.series) > maxQuerySeries:
		return q, fmt.Errorf("series must list 1 to %d properties", maxQuerySeries)
	case q.from <= 0 || q.to <= q.from:
		return q, errors.New("from and to are unix seconds, from before to")
	case q.maxPoints < 1 || q.maxPoints > maxMaxPoints:
		return q, fmt.Errorf("maxPoints must be 1 to %d", maxMaxPoints)
	}
	return q, nil
}

// runQuery answers a query, each series known and readable (readableBy).
// The recorded series is looked up first: an unknown name never reaches the
// decision, so it fetches no table and grows no cache.
func runQuery(st *store, q query, rawFrom int64, loc *time.Location, readable func(Series) bool) ([]SeriesHistory, error) {
	out := make([]SeriesHistory, 0, len(q.series))
	for _, s := range q.series {
		se, err := st.find(s[0], s[1])
		if errors.Is(err, sql.ErrNoRows) || err == nil && !readable(se) {
			out = append(out, SeriesHistory{Series: Series{Thing: s[0], Property: s[1]}, Refused: true})
			continue
		}
		if err != nil {
			return nil, err
		}
		points, before, err := st.history(se, q.from, q.to, q.maxPoints, rawFrom, loc)
		if err != nil {
			return nil, err
		}
		h := SeriesHistory{Series: se}
		h.Columns, h.Points = table(se.Kind, points, before)
		out = append(out, h)
	}
	return out, nil
}

// table lays the points out for a chart: min/max/avg for a gauge; for a counter,
// its index and what was consumed since the previous point (before: the index
// just before the first point); for an angle, its mean direction alone (a min
// and a max mean nothing on a circle).
func table(kind string, points []Point, before *float64) ([]string, [][]float64) {
	rows := make([][]float64, 0, len(points))
	if kind == "angle" {
		for _, p := range points {
			rows = append(rows, []float64{float64(p.T), p.Avg})
		}
		return []string{"t", "avg"}, rows
	}
	if kind != "counter" {
		for _, p := range points {
			rows = append(rows, []float64{float64(p.T), p.Min, p.Max, p.Avg})
		}
		return []string{"t", "min", "max", "avg"}, rows
	}
	var previous float64
	if before != nil {
		previous = *before
	} else if len(points) > 0 {
		previous = points[0].Min
	}
	for _, p := range points {
		// A counter going down was reset or replaced: no consumption shown
		rows = append(rows, []float64{float64(p.T), p.Last, max(0, p.Last-previous)})
		previous = p.Last
	}
	return []string{"t", "last", "delta"}, rows
}
