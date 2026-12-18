// Package ledger holds per-cycle funnel counters. Every pipeline stage bumps one
// counter, so a zero-yield cycle names the stage that produced nothing.
package ledger

import (
	"fmt"
	"sync/atomic"
	"time"
)

type Ledger struct {
	Queries      atomic.Uint64
	Hits         atomic.Uint64
	AfterFilter  atomic.Uint64
	Fetched      atomic.Uint64
	FetchFailed  atomic.Uint64
	RegexMatches atomic.Uint64
	VerifiedLive atomic.Uint64
	VerifiedDead atomic.Uint64
	NoCredits    atomic.Uint64
	Inconclusive atomic.Uint64

	Start time.Time
}

func New() *Ledger { return &Ledger{Start: time.Now()} }

// Reset clears every counter and restarts the clock. Called at the start of each
// cycle - without it the second cycle's funnel reports cumulative totals and
// hides what that cycle actually produced.
func (l *Ledger) Reset() {
	l.Queries.Store(0)
	l.Hits.Store(0)
	l.AfterFilter.Store(0)
	l.Fetched.Store(0)
	l.FetchFailed.Store(0)
	l.RegexMatches.Store(0)
	l.VerifiedLive.Store(0)
	l.VerifiedDead.Store(0)
	l.NoCredits.Store(0)
	l.Inconclusive.Store(0)
	l.Start = time.Now()
}

// Report prints the funnel. Each arrow is a stage; the first zero is where yield
// broke.
func (l *Ledger) Report() string {
	el := time.Since(l.Start).Round(time.Second)
	return fmt.Sprintf(
		"queries %d -> hits %d -> after path filter %d -> fetched %d (failed %d)\n"+
			"  -> regex matches %d -> verified live %d | permanent dead %d | no credits %d | inconclusive %d\n"+
			"  elapsed %s",
		l.Queries.Load(), l.Hits.Load(), l.AfterFilter.Load(),
		l.Fetched.Load(), l.FetchFailed.Load(),
		l.RegexMatches.Load(), l.VerifiedLive.Load(),
		l.VerifiedDead.Load(), l.NoCredits.Load(), l.Inconclusive.Load(),
		el,
	)
}
