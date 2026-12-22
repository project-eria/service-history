package main

import (
	"encoding/json"
	"errors"
	"github.com/project-eria/go-wot/producer"
	"math"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	eriaconsumer "github.com/project-eria/eria-core/consumer"
)

func TestHistory(t *testing.T) {
	st, err := openStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	temperature, _ := st.series("urn:eria:test:1", "temperature", "gauge")
	water, err := st.series("urn:eria:test:1", "water", "counter")
	if err != nil {
		t.Fatal(err)
	}
	// Same property again: same series
	if again, _ := st.series("urn:eria:test:1", "water", "counter"); again.ID != water.ID {
		t.Fatalf("series created twice: %d and %d", water.ID, again.ID)
	}

	// Three hours from t0, one sample every 20 minutes: the temperature goes
	// 20, 21, 22 each hour, the water index grows by 5 per sample.
	const t0 = int64(1_800_000_000 - 1_800_000_000%hour)
	for i := int64(0); i < 9; i++ {
		st.add(temperature.ID, t0+i*1200, float64(20+i%3))
		st.add(water.ID, t0+i*1200, float64(100+i*5))
	}
	if err := st.flush(); err != nil {
		t.Fatal(err)
	}
	end := t0 + 3*hour

	// Short range: raw samples, one point each
	points, before, err := st.history(temperature, t0, end, 500, 0, time.UTC)
	if err != nil || len(points) != 9 || before != nil {
		t.Fatalf("raw: %d points, before=%v, err=%v", len(points), before, err)
	}

	// Long range: the hourly table. Rolled up twice: the last hour is rewritten
	// without doubling anything
	for range 2 {
		if err := st.rollup(end); err != nil {
			t.Fatal(err)
		}
	}
	want := []Point{
		{T: t0, Min: 20, Max: 22, Avg: 21, Last: 22, N: 3},
		{T: t0 + hour, Min: 20, Max: 22, Avg: 21, Last: 22, N: 3},
		{T: t0 + 2*hour, Min: 20, Max: 22, Avg: 21, Last: 22, N: 3},
	}
	if points, _, _ = st.history(temperature, t0, end, 3, 0, time.UTC); !reflect.DeepEqual(points, want) {
		t.Fatalf("hourly: %+v", points)
	}
	// Raw samples purged: a short range falls back on the hourly table
	if n, _ := st.purge(end); n != 18 {
		t.Fatalf("purged %d raw samples, want 18", n)
	}
	if points, _, _ = st.history(temperature, t0, end, 500, end, time.UTC); !reflect.DeepEqual(points, want) {
		t.Fatalf("hourly after purge: %+v", points)
	}

	// Counter over the last two hours: 15 consumed in each, counted from the
	// index at the end of the first hour (110)
	points, before, _ = st.history(water, t0+hour, end, 500, end, time.UTC)
	if before == nil || *before != 110 {
		t.Fatalf("before: %v", before)
	}
	columns, rows := table("counter", points, before)
	wantRows := [][]float64{{float64(t0 + hour), 125, 15}, {float64(t0 + 2*hour), 140, 15}}
	if !reflect.DeepEqual(columns, []string{"t", "last", "delta"}) || !reflect.DeepEqual(rows, wantRows) {
		t.Fatalf("counter table: %v %v", columns, rows)
	}

	// The whole query, as the action runs it
	q, err := parseQuery(map[string]interface{}{
		"series": []interface{}{map[string]interface{}{"thing": "urn:eria:test:1", "property": "temperature"}},
		"from":   float64(t0),
	}, end)
	if err != nil {
		t.Fatal(err)
	}
	out, err := runQuery(st, q, end, time.UTC, readAll)
	if err != nil || len(out) != 1 || out[0].Kind != "gauge" || len(out[0].Points) != 3 {
		t.Fatalf("query: %+v err=%v", out, err)
	}
	q.series[0][1] = "missing"
	// A series refused, and one never recorded: the same answer, and the
	// decision asked for the recorded one only
	var asked []string
	readable := func(se Series) bool { asked = append(asked, se.Property); return se.Property != "water" }
	q.series = [][2]string{{"urn:eria:test:1", "temperature"}, {"urn:eria:test:1", "water"}, {"urn:eria:test:1", "missing"}}
	out, err = runQuery(st, q, end, time.UTC, readable)
	if err != nil || len(out) != 3 || out[0].Refused || len(out[0].Points) != 3 {
		t.Fatalf("query: %+v err=%v", out, err)
	}
	refused := func(property string) SeriesHistory {
		return SeriesHistory{Series: Series{Thing: "urn:eria:test:1", Property: property}, Refused: true}
	}
	if !reflect.DeepEqual(out[1], refused("water")) || !reflect.DeepEqual(out[2], refused("missing")) {
		t.Fatalf("refused and unknown: %+v %+v", out[1], out[2])
	}
	if !reflect.DeepEqual(asked, []string{"temperature", "water"}) {
		t.Fatalf("decided for %v, not for an unknown series", asked)
	}
}

func TestParseQueryRefuses(t *testing.T) {
	one := []interface{}{map[string]interface{}{"thing": "a", "property": "b"}}
	for name, in := range map[string]interface{}{
		"not an object": "x",
		"no series":     map[string]interface{}{"from": 1.0},
		"no from":       map[string]interface{}{"series": one},
		"to before":     map[string]interface{}{"series": one, "from": 10.0, "to": 5.0},
		"too many":      map[string]interface{}{"series": one, "from": 1.0, "maxPoints": 1e6},
	} {
		if _, err := parseQuery(in, 100); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestChanged(t *testing.T) {
	for _, c := range []struct {
		last, value, deadband float64
		want                  bool
	}{
		{20, 20, 0, false},      // same value, no deadband
		{20, 20.05, 0.1, false}, // inside the deadband
		{20, 20.5, 0.1, true},
		{20, 19.5, 0.1, true},
		{100, 101, 0, true}, // counter: every change
	} {
		if got := changed(c.last, c.value, c.deadband); got != c.want {
			t.Errorf("changed(%v, %v, %v) = %v", c.last, c.value, c.deadband, got)
		}
	}
}

func TestLocalDays(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	at := func(day, hour, minute int) int64 {
		return time.Date(2026, time.October, day, hour, minute, 0, 0, paris).Unix()
	}
	// 2026-10-25: back to winter time in Paris, a day of 25 hours
	bucket := byLocalDays(1, paris)
	for _, ts := range []int64{at(25, 0, 0), at(25, 1, 30), at(25, 12, 0), at(25, 23, 59)} {
		if got := bucket(ts); got != at(25, 0, 0) {
			t.Errorf("bucket(%s) = %s", time.Unix(ts, 0).In(paris), time.Unix(got, 0).In(paris))
		}
	}
	if got := bucket(at(26, 0, 10)); got != at(26, 0, 0) || got-at(25, 0, 0) != 25*hour {
		t.Errorf("next day starts at %s", time.Unix(got, 0).In(paris))
	}

	// 30 days asked in 30 points across the time change: still one bar per day
	st, err := openStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	water, _ := st.series("urn:eria:test:1", "water", "counter")
	for d := 1; d <= 30; d++ {
		st.add(water.ID, at(d, 8, 0), float64(d*10))
		st.add(water.ID, at(d, 20, 0), float64(d*10+5))
	}
	if err := st.flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.rollup(at(31, 0, 0)); err != nil {
		t.Fatal(err)
	}
	points, _, err := st.history(water, at(1, 0, 0), at(31, 0, 0), 30, 0, paris)
	if err != nil || len(points) != 30 {
		t.Fatalf("%d points, err=%v", len(points), err)
	}
	for i, p := range points {
		if p.T != at(i+1, 0, 0) || p.N != 2 || p.Last != float64((i+1)*10+5) {
			t.Fatalf("day %d: %+v", i+1, p)
		}
	}
}

// fakeProperty fails until it has a value.
type fakeProperty struct {
	value interface{}
	reads int
}

func (p *fakeProperty) Value() (interface{}, error) {
	p.reads++
	if p.value == nil {
		return nil, errors.New("denied")
	}
	return p.value, nil
}
func (p *fakeProperty) Observe(eriaconsumer.PropertyObserver) (uint16, error) { return 0, nil }
func (p *fakeProperty) UnObserve(uint16) error                                { return nil }

func TestCatchUp(t *testing.T) {
	st, err := openStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	property := &fakeProperty{}
	r := newRecorder(st, []SeriesConfig{{Thing: "tic", Property: "papp"}})
	r.tracks[0].property = property // as once connected

	// Not readable yet: asked again at each catch-up, nothing recorded
	r.catchUp()
	r.catchUp()
	if property.reads != 2 || len(st.pending) != 0 {
		t.Fatalf("waiting: %d reads, %d samples", property.reads, len(st.pending))
	}
	// Readable: recorded at the next catch-up, then left to the heartbeat
	property.value = 1200.0
	r.catchUp()
	r.catchUp()
	if property.reads != 3 || len(st.pending) != 1 {
		t.Fatalf("caught up: %d reads, %d samples", property.reads, len(st.pending))
	}
	r.heartbeat()
	if property.reads != 4 || len(st.pending) != 2 {
		t.Fatalf("heartbeat: %d reads, %d samples", property.reads, len(st.pending))
	}
}

func readAll(Series) bool { return true }

// The rules before any decision: no token checked, everything; a guarded call
// without a caller, nothing.
func TestReadableBy(t *testing.T) {
	se := Series{Thing: "urn:eria:test:1", Property: "temperature"}
	if !readableBy(producer.Caller{Unguarded: true}, false)(se) {
		t.Error("a guard not active: everything")
	}
	if readableBy(producer.Caller{}, false)(se) {
		t.Error("a guarded call without a caller: nothing")
	}
	if readableBy(producer.Caller{Token: "x"}, false)(se) {
		t.Error("no guard to decide with: nothing")
	}
}

// A readable series keeps its columns and points, even none in the range; a
// refused one has neither.
func TestSeriesHistoryJSON(t *testing.T) {
	se := Series{Thing: "urn:eria:x", Property: "temperature", Kind: "gauge"}
	columns, rows := table("gauge", nil, nil)
	empty, _ := json.Marshal(SeriesHistory{Series: se, Columns: columns, Points: rows})
	if string(empty) != `{"thing":"urn:eria:x","property":"temperature","kind":"gauge","columns":["t","min","max","avg"],"points":[]}` {
		t.Errorf("readable, no point: %s", empty)
	}
	refused, _ := json.Marshal(SeriesHistory{Series: Series{Thing: "urn:eria:x", Property: "temperature"}, Refused: true})
	if string(refused) != `{"thing":"urn:eria:x","property":"temperature","kind":"","refused":true}` {
		t.Errorf("refused: %s", refused)
	}
}

// A gateway restarting gives 0 before the index of its meter: not recorded,
// neither at a change nor at a heartbeat.
func TestCounterZeroIgnored(t *testing.T) {
	st, err := openStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	r := newRecorder(st, []SeriesConfig{
		{Thing: "eauFroide", Property: "liters", Kind: "counter"},
		{Thing: "weather", Property: "uvIndex", Kind: "gauge"},
	})
	for _, track := range r.tracks {
		if track.series, err = st.series(track.config.Thing, track.config.Property, track.config.Kind); err != nil {
			t.Fatal(err)
		}
		r.record(track, 0.0, true)
	}
	water, uv := r.tracks[0], r.tracks[1]
	if water.seen || !uv.seen {
		t.Fatalf("a 0 is kept for a gauge only: water %v, uv %v", water.seen, uv.seen)
	}
	r.record(water, 523000.0, false)
	r.record(water, 0.0, false)
	r.record(water, 0.0, true)
	if water.last != 523000 {
		t.Fatalf("index lost at the restart: %v", water.last)
	}
}

// The mean of a direction goes round the north, from the raw samples and from
// the hourly table alike.
func TestAngle(t *testing.T) {
	st, err := openStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.close()
	wind, _ := st.series("weather", "windAngle", "angle")
	const t0 = int64(1_800_000_000 - 1_800_000_000%day)
	for i, v := range []float64{350, 10, 20, 340} { // hour 1: 350, 10; hour 2: 20, 340
		st.add(wind.ID, t0+int64(i)*1800, v)
	}
	if err := st.flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.rollup(t0 + 2*hour); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ to, maxPoints, want int64 }{{t0 + 2*hour, 2, 2}, {t0 + day, 1, 1}} {
		points, before, err := st.history(wind, t0, c.to, c.maxPoints, 0, time.UTC)
		if err != nil || int64(len(points)) != c.want {
			t.Fatalf("%d points, want %d, err=%v", len(points), c.want, err)
		}
		columns, rows := table("angle", points, before)
		if !reflect.DeepEqual(columns, []string{"t", "avg"}) {
			t.Fatalf("columns %v", columns)
		}
		for _, r := range rows {
			if off := math.Abs(math.Remainder(r[1], 360)); off > 1e-9 || r[1] < 0 || r[1] >= 360 {
				t.Errorf("mean %v, want north", r[1])
			}
		}
	}
	if d := direction(-1, -1); math.Abs(d-225) > 1e-9 {
		t.Errorf("south-west: %v", d)
	}
}
