package dav

import (
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_QueryClientLimits(t *testing.T) {
	t.Run("Section8_6_1_And_8_6_2_ClientLimitHandling", func(t *testing.T) {
		body := addressbookQuery(getetagProp, anyFNFilter, `<card:limit><card:nresults>1</card:nresults></card:limit>`)

		respBody := serveDirectAs(queryServer(nil).Report, &store.User{ID: 1}, "REPORT", queryCollection, "1", body).Body.String()

		if strings.Count(respBody, ".vcf") > 1 {
			t.Log("RFC 6352 Section 8.6.1: server ignored the client limit, which the RFC explicitly permits")
			return
		}
		assertBodyMentions(t, "RFC 6352 Section 8.6.2: truncated query results carry a 507 response for the Request-URI and a DAV:number-of-matches-within-limits element", respBody,
			[]string{"507 Insufficient Storage", "d:number-of-matches-within-limits"},
			[]string{"card:number-of-matches-within-limits"})
	})
}
