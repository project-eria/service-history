package main

import (
	"database/sql"
	"math"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// samples and hourly are clustered on (series, ts): reading a time range of one
// series is a single sequential scan.
const schema = `
CREATE TABLE IF NOT EXISTS series (
	id       INTEGER PRIMARY KEY,
	thing    TEXT NOT NULL,
	property TEXT NOT NULL,
	kind     TEXT NOT NULL,
	UNIQUE (thing, property)
);
CREATE TABLE IF NOT EXISTS samples (
	series INTEGER NOT NULL,
	ts     INTEGER NOT NULL,
	value  REAL NOT NULL,
	PRIMARY KEY (series, ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS hourly (
	series INTEGER NOT NULL,
	ts     INTEGER NOT NULL,
	min    REAL NOT NULL,
	max    REAL NOT NULL,
	avg    REAL NOT NULL,
	last   REAL NOT NULL,
	n      INTEGER NOT NULL,
	PRIMARY KEY (series, ts)
) WITHOUT ROWID;`

const (
	hour = 3600
	day  = 24 * hour
)

// byWidth starts a bucket every width seconds; hours start the same in UTC and
// in the house timezone.
// ponytail: wrong for a timezone offset by half an hour; give the hourly table
// the location if the house ever moves to one.
func byWidth(width int64) func(int64) int64 {
	return func(ts int64) int64 { return ts - ts%width }
}

// byLocalDays starts a bucket at midnight of the location, every given number of
// days: a day of time change is one bucket of 23 or 25 hours.
func byLocalDays(days int64, loc *time.Location) func(int64) int64 {
	return func(ts int64) int64 {
		// Days counted on the wall clock, then midnight read back in the location
		_, offset := time.Unix(ts, 0).In(loc).Zone()
		wall := ts + int64(offset)
		wall -= wall % (days * day)
		t := time.Unix(wall, 0).UTC()
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc).Unix()
	}
}

// Both tables read as points, so the same code aggregates raw samples and hourly rows.
const (
	samplesColumns = "ts, value, value, value, value, 1 FROM samples"
	hourlyColumns  = "ts, min, max, avg, last, n FROM hourly"
)

// Series is a recorded property of a remote Thing.
type Series struct {
	ID       int64  `json:"-"`
	Thing    string `json:"thing"` // Thing Description id
	Property string `json:"property"`
	Kind     string `json:"kind"` // gauge, counter or angle
}

// Point is the summary of a series over a time bucket starting at T (unix seconds).
type Point struct {
	T                   int64
	Min, Max, Avg, Last float64
	N                   int64
}

type sample struct {
	series, ts int64
	value      float64
}

type store struct {
	db      *sql.DB
	mu      sync.Mutex
	pending []sample // waiting for the next flush
}

func openStore(path string) (*store, error) {
	// WAL: the charts read while the recorder writes
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &store{db: db}, nil
}

// close writes the pending samples, then closes the database.
func (s *store) close() error {
	err := s.flush()
	s.db.Close()
	return err
}

// series gives the series of a property, created on first use.
func (s *store) series(thing, property, kind string) (Series, error) {
	out := Series{Thing: thing, Property: property, Kind: kind}
	err := s.db.QueryRow(`INSERT INTO series (thing, property, kind) VALUES (?, ?, ?)
		ON CONFLICT (thing, property) DO UPDATE SET kind = excluded.kind RETURNING id`,
		thing, property, kind).Scan(&out.ID)
	return out, err
}

func (s *store) find(thing, property string) (Series, error) {
	out := Series{Thing: thing, Property: property}
	err := s.db.QueryRow(`SELECT id, kind FROM series WHERE thing = ? AND property = ?`, thing, property).Scan(&out.ID, &out.Kind)
	return out, err
}

func (s *store) list() ([]Series, error) {
	rows, err := s.db.Query(`SELECT id, thing, property, kind FROM series ORDER BY thing, property`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := []Series{}
	for rows.Next() {
		var se Series
		if err := rows.Scan(&se.ID, &se.Thing, &se.Property, &se.Kind); err != nil {
			return nil, err
		}
		list = append(list, se)
	}
	return list, rows.Err()
}

// add queues a sample; flush writes the queue.
func (s *store) add(series, ts int64, value float64) {
	s.mu.Lock()
	s.pending = append(s.pending, sample{series, ts, value})
	s.mu.Unlock()
}

// flush writes the queued samples in one transaction: one disk sync for all of
// them, instead of one per sample. A failed batch goes back to the queue.
func (s *store) flush() error {
	s.mu.Lock()
	batch := s.pending
	s.pending = nil
	s.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	if err := s.write(batch); err != nil {
		s.mu.Lock()
		s.pending = append(batch, s.pending...)
		s.mu.Unlock()
		return err
	}
	return nil
}

func (s *store) write(batch []sample) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Two samples in the same second: the last one wins
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO samples (series, ts, value) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, sa := range batch {
		if _, err := stmt.Exec(sa.series, sa.ts, sa.value); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// points reads [from, to) of a series and groups it in buckets; bucket gives the
// start of the bucket of a date.
// ponytail: the average weighs each sample the same, so a value that changes
// often counts more; weigh by duration if a chart needs the true mean.
func (s *store) points(columns string, se Series, from, to int64, bucket func(int64) int64) ([]Point, error) {
	rows, err := s.db.Query(`SELECT `+columns+` WHERE series = ? AND ts >= ? AND ts < ? ORDER BY ts`, se.ID, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Point{}
	var north, east float64 // angle: the directions of the bucket, added as arrows
	for rows.Next() {
		var p Point
		if err := rows.Scan(&p.T, &p.Min, &p.Max, &p.Avg, &p.Last, &p.N); err != nil {
			return nil, err
		}
		p.T = bucket(p.T)
		sin, cos := math.Sincos(p.Avg * math.Pi / 180)
		sin, cos = sin*float64(p.N), cos*float64(p.N)
		if n := len(out); n > 0 && out[n-1].T == p.T {
			b := &out[n-1]
			b.Min, b.Max = min(b.Min, p.Min), max(b.Max, p.Max)
			if se.Kind == "angle" {
				north, east = north+cos, east+sin
				b.Avg = direction(north, east)
			} else {
				b.Avg = (b.Avg*float64(b.N) + p.Avg*float64(p.N)) / float64(b.N+p.N)
			}
			b.Last, b.N = p.Last, b.N+p.N
		} else {
			north, east = cos, sin
			out = append(out, p)
		}
	}
	return out, rows.Err()
}

// direction gives the angle of an arrow, in degrees from the north [0, 360):
// the mean of 350° and 10° is 0°, not 180°.
func direction(north, east float64) float64 {
	a := math.Atan2(east, north) * 180 / math.Pi
	if a < 0 {
		a += 360
	}
	return math.Mod(a, 360) // a hair under 0 gives 360
}

// rollup refreshes the hourly table of every series, from its last hour on (that
// one is rewritten: it was incomplete when it was written).
func (s *store) rollup(now int64) error {
	list, err := s.list()
	if err != nil {
		return err
	}
	for _, se := range list {
		var from int64
		if err := s.db.QueryRow(`SELECT coalesce(max(ts), 0) FROM hourly WHERE series = ?`, se.ID).Scan(&from); err != nil {
			return err
		}
		hours, err := s.points(samplesColumns, se, from, now+1, byWidth(hour))
		if err != nil {
			return err
		}
		for _, p := range hours {
			if _, err := s.db.Exec(`INSERT OR REPLACE INTO hourly (series, ts, min, max, avg, last, n) VALUES (?, ?, ?, ?, ?, ?, ?)`,
				se.ID, p.T, p.Min, p.Max, p.Avg, p.Last, p.N); err != nil {
				return err
			}
		}
	}
	return nil
}

// purge deletes the raw samples older than the date; call it after rollup, the
// hourly table keeps them summarized.
func (s *store) purge(before int64) (int64, error) {
	res, err := s.db.Exec(`DELETE FROM samples WHERE ts < ?`, before-before%hour)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// history gives about maxPoints points of a series over [from, to), and the
// last value known before from (the starting index of a counter). A long range,
// or one older than rawFrom (where raw samples were purged), reads the hourly
// table. Buckets of a day or more are whole days of the location: the nearest
// number of days, so a month of 30 days asked in 30 points gives days even when
// the time changes in it.
func (s *store) history(se Series, from, to, maxPoints, rawFrom int64, loc *time.Location) (points []Point, before *float64, err error) {
	width := max(1, (to-from+maxPoints-1)/maxPoints)
	bucket := byWidth(width)
	columns, lastColumn := samplesColumns, "value FROM samples"
	if width >= hour || from < rawFrom {
		columns, lastColumn = hourlyColumns, "last FROM hourly"
		bucket = byWidth((width + hour - 1) / hour * hour)
		if width >= day {
			bucket = byLocalDays((width+day/2)/day, loc)
		}
		from = bucket(from) // whole buckets, so that "before" is the value just before the first one
	}
	if points, err = s.points(columns, se, from, to, bucket); err != nil {
		return nil, nil, err
	}
	var v float64
	switch err = s.db.QueryRow(`SELECT `+lastColumn+` WHERE series = ? AND ts < ? ORDER BY ts DESC LIMIT 1`, se.ID, from).Scan(&v); err {
	case nil:
		before = &v
	case sql.ErrNoRows:
		err = nil
	}
	return points, before, err
}
