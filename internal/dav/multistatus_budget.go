package dav

import (
	"bytes"
	"encoding/xml"
	"errors"
)

var errMultistatusTooLarge = errors.New("multistatus response exceeds configured limit")

type boundedXMLBuffer struct {
	bytes.Buffer
	limit int
}

func (b *boundedXMLBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-b.Len() {
		return 0, errMultistatusTooLarge
	}
	return b.Buffer.Write(p)
}

// multistatusByteBudget bounds a report's answer while it is still being built.
// writeBoundedMultiStatus enforces the configured multistatus byte ceiling only
// once the whole answer is encoded, and a report whose responses carry vCard or
// iCalendar data would by then hold every converted card or event in memory --
// up to the response limit of near-maximum resources -- only to answer 507.
//
// A report charges each response in the form the answer carries it -- built
// with only the data the selection keeps and finished by
// reportResponseFinisher -- with the octets that response encodes to inside
// the multistatus. The charges sum to the encoding less the multistatus
// element around the responses, so once they pass the ceiling the finished
// multistatus cannot fit and the encoder would refuse it anyway. Stopping
// there, before the next resource is read or converted, changes no answer: a
// report the encoder accepts never exhausts the budget.
type multistatusByteBudget struct {
	remaining int
}

// newMultistatusByteBudget starts a budget at the configured multistatus byte
// ceiling, the one writeBoundedMultiStatus encodes against.
func (h *DavServer) newMultistatusByteBudget() *multistatusByteBudget {
	_, maxBytes := h.multistatusLimits()
	return &multistatusByteBudget{remaining: maxBytes}
}

// spend charges the octets resp encodes to and reports errMultistatusTooLarge,
// the error the encoder's ceiling produces, once the charges pass the ceiling.
// The encoding is counted rather than kept, and stops at the ceiling, so a
// response far past it costs no more than the budget left. An error encoding
// resp is returned as it is: the multistatus carrying resp would fail with it.
func (b *multistatusByteBudget) spend(resp response) error {
	_, err := b.spendBatch([]response{resp}, 0)
	return err
}

// spendBatch charges what responses encode to, less already -- octets the
// caller charged for them before -- and returns the octets charged. It reports
// errMultistatusTooLarge once the charges pass the ceiling, and returns any
// other encoding error as it is.
func (b *multistatusByteBudget) spendBatch(responses []response, already int) (int, error) {
	counter := &budgetCounter{limit: max(b.remaining, 0) + already}
	encoder := xml.NewEncoder(counter)
	var err error
	for i := range responses {
		if err = encoder.EncodeElement(responses[i], xml.StartElement{Name: xml.Name{Local: "d:response"}}); err != nil {
			break
		}
	}
	if err == nil {
		err = encoder.Flush()
	}
	if errors.Is(err, errMultistatusTooLarge) {
		b.remaining = -1
		return 0, errMultistatusTooLarge
	}
	if err != nil {
		return 0, err
	}
	n := max(counter.n-already, 0)
	if n > b.remaining {
		b.remaining = -1
		return 0, errMultistatusTooLarge
	}
	b.remaining -= n
	return n, nil
}

// budgetCounter counts what is written to it and refuses the write that
// takes the count past limit.
type budgetCounter struct {
	n     int
	limit int
}

func (c *budgetCounter) Write(p []byte) (int, error) {
	if len(p) > c.limit-c.n {
		return 0, errMultistatusTooLarge
	}
	c.n += len(p)
	return len(p), nil
}
