package main

import (
	"errors"
	"flag"
	"fmt"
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
	// (water or energy index: charts show the consumption between two points)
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
		if s.Kind != "gauge" && s.Kind != "counter" {
			zlog.Fatal().Str("thing", s.Thing).Str("property", s.Property).Str("kind", s.Kind).Msg("[main] series kind must be gauge or counter")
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
		"Recorded properties {thing, property, kind}",
		seriesData,
		interaction.PropertyReadOnly(true),
	))

	queryInput, _ := dataSchema.NewObject()
	queryOutput, _ := dataSchema.NewArray()
	td.AddAction(interaction.NewAction(
		"query",
		"Query the history",
		"Gives the points of {series: [{thing, property}], from, to, maxPoints} (unix seconds), one {thing, property, kind, columns, points} per series",
		interaction.ActionInput(&queryInput),
		interaction.ActionOutput(&queryOutput),
	))
	return td
}

func setHandlers(t producer.ExposedThing, st *store) {
	t.SetPropertyReadHandler("series", func(producer.ExposedThing, string, map[string]interface{}) (interface{}, error) {
		return st.list()
	})

	t.SetActionHandler("query", func(value interface{}, _ map[string]interface{}) (interface{}, error) {
		now := time.Now().Unix()
		q, err := parseQuery(value, now)
		if err != nil {
			return nil, err
		}
		out, err := runQuery(st, q, rawFrom(now), eria.Location())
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

// SeriesHistory is the answer of "query" for one series: points are rows of columns.
type SeriesHistory struct {
	Series
	Columns []string    `json:"columns"`
	Points  [][]float64 `json:"points"`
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

func runQuery(st *store, q query, rawFrom int64, loc *time.Location) ([]SeriesHistory, error) {
	out := make([]SeriesHistory, 0, len(q.series))
	for _, s := range q.series {
		se, err := st.find(s[0], s[1])
		if err != nil {
			return nil, fmt.Errorf("unknown series %s %s", s[0], s[1])
		}
		points, before, err := st.history(se.ID, q.from, q.to, q.maxPoints, rawFrom, loc)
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
// just before the first point).
func table(kind string, points []Point, before *float64) ([]string, [][]float64) {
	rows := make([][]float64, 0, len(points))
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
