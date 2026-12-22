package main

import (
	"math"
	"sync"
	"time"

	eria "github.com/project-eria/eria-core"
	eriaconsumer "github.com/project-eria/eria-core/consumer"
	zlog "github.com/rs/zerolog/log"
)

// track is a configured series and what the recorder knows about it.
type track struct {
	config   SeriesConfig
	series   Series
	property eriaconsumer.Property // nil until the remote Thing is connected
	last     float64
	seen     bool
}

// recorder writes the values of the configured properties to the store: each
// change (WebSocket observation), and every value at each heartbeat.
type recorder struct {
	st     *store
	pass   sync.Mutex // one reading pass at a time (heartbeat, catchUp)
	mu     sync.Mutex // guards last/seen: observations come from several goroutines
	tracks []*track
}

func newRecorder(st *store, series []SeriesConfig) *recorder {
	r := &recorder{st: st}
	for _, s := range series {
		r.tracks = append(r.tracks, &track{config: s})
	}
	return r
}

// heartbeat reads and records every property. It dates the silences (a Thing
// that stops answering leaves a gap) and covers the properties that can't be
// observed.
// ponytail: after a Thing changes address, eria-core keeps its observations on
// the old one, so only the heartbeat records it until the app restarts.
func (r *recorder) heartbeat() { r.read(false) }

// catchUp does the same for the series that never gave a value: a Thing that
// was away at the start, or not readable yet, is recorded within a minute of
// its return, not at the next heartbeat.
func (r *recorder) catchUp() { r.read(true) }

func (r *recorder) read(waitingOnly bool) {
	r.pass.Lock()
	defer r.pass.Unlock()
	for _, t := range r.tracks {
		if waitingOnly && r.hasValue(t) {
			continue
		}
		if t.property == nil && !r.connect(t) {
			continue
		}
		value, err := t.property.Value()
		if err != nil {
			zlog.Warn().Err(err).Str("thing", t.config.Thing).Str("property", t.config.Property).Msg("[main:read] can't read the property")
			continue
		}
		r.record(t, value, true)
	}
}

func (r *recorder) hasValue(t *track) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return t.seen
}

// connect finds the Thing of a series and observes its property; false while
// the Thing is not connected.
func (r *recorder) connect(t *track) bool {
	log := zlog.With().Str("thing", t.config.Thing).Str("property", t.config.Property).Logger()
	remote, ok := eria.Consumer().ThingFromTag(t.config.Thing).(*eriaconsumer.EriaThing)
	if !ok || remote == nil {
		return false
	}
	// The series is filed under the id the coordinator's inventory gives
	// this address, the one the service token is for: a Thing answering at
	// another's address can't feed that other's history (H09)
	id := remote.GetThingDescription().ID
	// (with an inventory, an address outside it is not recorded either)
	if listed, held := eria.InventoryID(remote.URL()); held && listed != id {
		log.Error().Str("td", id).Str("inventory", listed).Msg("[main:connect] the TD names another Thing than the inventory, or none: not recorded")
		return false
	}
	series, err := r.st.series(id, t.config.Property, t.config.Kind)
	if err != nil {
		log.Error().Err(err).Msg("[main:connect] can't register the series")
		return false
	}
	t.series = series
	t.property = remote.Property(t.config.Property)
	if _, err := t.property.Observe(func(value interface{}, err error) {
		if err == nil {
			r.record(t, value, false)
		}
	}); err != nil {
		log.Warn().Err(err).Msg("[main:connect] property not observed, recorded at each heartbeat only")
	}
	log.Info().Str("id", series.Thing).Msg("[main:connect] recording")
	return true
}

// record queues a value; unless forced (heartbeat), only a change of at least
// the deadband is kept.
func (r *recorder) record(t *track, value interface{}, force bool) {
	v, ok := number(value)
	if !ok {
		zlog.Warn().Str("thing", t.config.Thing).Str("property", t.config.Property).Interface("value", value).Msg("[main:record] not a number, ignored")
		return
	}
	// A gateway that restarts gives 0 until its meter answers: recorded, the
	// next value would count the whole index as consumption.
	if t.config.Kind == "counter" && v == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !force && t.seen && !changed(t.last, v, t.config.Deadband) {
		return
	}
	t.last, t.seen = v, true
	r.st.add(t.series.ID, time.Now().Unix(), v)
}

func changed(last, value, deadband float64) bool {
	return value != last && math.Abs(value-last) >= deadband
}

// number converts a property value; a boolean (on/off) is recorded as 1/0.
func number(value interface{}) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}
