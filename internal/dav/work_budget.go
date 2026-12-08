package dav

import (
	"github.com/jw6ventures/calcard/internal/ical"
)

// reportWorkBudget bounds the recurrence and observance work every evaluation
// and reading of one REPORT may spend together, on top of each evaluation's own
// per-call cap inside ical (2,000,000 units, a few tenths of a second at its
// worst). Measured on thirty resources whose zones each cost several million
// units to follow, a calendar-query, an expansion and a free-busy report each
// end after about 2 seconds with it, where without it a calendar-query takes 9
// seconds and a free-busy report 21. A calendar of a thousand ordinary
// recurring resources, which share their zone's rules, is answered exactly,
// so no ordinary REPORT is touched. The UI's events listing
// (eventsJSONWorkBudget) is sized the same.
const reportWorkBudget = 20_000_000

// transferMemberWork is the recurrence and observance work each member of a
// collection COPY or MOVE adds to the pool its validation draws on. An ordinary
// member costs the pool between nothing and about 2,200 units however its series
// recurs, measured with the zone's rules already listed: a daily series of two
// years or a weekday series of 900 instances in America/New_York or an
// Outlook-style zone take 2,200 and 2,000, an unbounded daily one 1,100, and an
// hourly series of 1,000 instances 2,000. 10,000 leaves the costliest of them
// more than four times its cost.
const transferMemberWork = 10_000

// transferWorkBudget is the pool one attempt of a transfer of members members
// validates them on: what a single object may cost, ical.ObjectWorkBudget, so
// that any one member PUT accepted can be transferred however cold the zone
// listings are, and the allowance of every member besides. A collection of
// ordinary members therefore never runs the pool dry, whatever its size, and one
// of hostile members costs the attempt that many allowances and one object's
// worth more. Each attempt validates on a pool of its own, and revalidates the
// members that changed after it read them on another sized to those members
// alone; a transfer the store sends back for another attempt makes at most
// 1 + maxResourceStateRetries attempts.
func transferWorkBudget(members int) int {
	return ical.ObjectWorkBudget + members*transferMemberWork
}
