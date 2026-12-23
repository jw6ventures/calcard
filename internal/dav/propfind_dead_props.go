package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// deadPropertiesForResponses reads the stored dead properties (RFC 4918 §4.2)
// the responses can be answered with, keyed by canonical resource path: only
// those mask selects, their names alone for DAV:propname. Every read goes a
// page at a time, bounded in rows and transferred octets by the store, and,
// when a budget of mask's caps it, each page is charged before the next is
// read (readSentDeadProperties, readSourceDeadProperties). A read that cannot
// fit its budget is an answer that cannot fit the multistatus ceiling,
// refused with errMultistatusTooLarge rather than read whole.
func (h *DavServer) deadPropertiesForResponses(ctx context.Context, user *store.User, responses []response, mask propDecorationMask) (map[string][]store.DeadProperty, error) {
	result := make(map[string][]store.DeadProperty)
	if h.store == nil || h.store.DeadProperties == nil {
		return result, nil
	}
	if mask.deadSelected && len(mask.deadNames) == 0 {
		return result, nil
	}
	seen := make(map[string]struct{})
	paths := make([]string, 0, len(responses))
	for _, response := range responses {
		if len(response.Propstat) == 0 {
			continue
		}
		resourcePath := normalizeDAVHref(response.Href)
		if !strings.HasPrefix(resourcePath, calendarPrefix+"/") && !strings.HasPrefix(resourcePath, addressBookPrefix+"/") {
			continue
		}
		canonicalPath, err := h.canonicalDAVPath(ctx, user, resourcePath)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[canonicalPath]; ok {
			continue
		}
		seen[canonicalPath] = struct{}{}
		paths = append(paths, canonicalPath)
	}
	if len(paths) == 0 {
		return result, nil
	}
	var names []store.QName
	if mask.deadSelected {
		names = mask.deadNames
	}
	repo := h.store.DeadProperties
	pager := func(names []store.QName) deadPropertyPager {
		if mask.deadNamesOnly {
			return func(ctx context.Context, after *store.DeadProperty, maxBytes int) (store.DeadPropertyPage, error) {
				return repo.ListNamesByResources(ctx, paths, after, maxBytes)
			}
		}
		return func(ctx context.Context, after *store.DeadProperty, maxBytes int) (store.DeadPropertyPage, error) {
			return repo.ListByResourcesSelected(ctx, paths, names, after, maxBytes)
		}
	}
	sent := func(names []store.QName) ([]store.DeadProperty, error) {
		if names != nil && len(names) == 0 {
			return nil, nil
		}
		if mask.deadBudget != nil && (mask.deadValuesSent || mask.deadNamesOnly) {
			return readSentDeadProperties(ctx, pager(names), mask.deadBudget, mask.deadNamesOnly)
		}
		return readAllDeadProperties(ctx, pager(names))
	}
	var properties []store.DeadProperty
	var err error
	switch {
	case mask.deadSources != nil && !mask.deadValuesSent:
		properties, err = readSourceDeadProperties(ctx, pager(names), mask.deadSources)
	case mask.deadSources != nil:
		// RFC 3253 §3.8: only a property the request nests DAV:property
		// elements under has its hrefs replaced; the others are answered
		// as stored, and charged as PROPFIND charges them.
		sourceNames, sentNames := partitionQNames(names, mask.deadSourceNames)
		if len(sourceNames) > 0 {
			properties, err = readSourceDeadProperties(ctx, pager(sourceNames), mask.deadSources)
		}
		if err == nil {
			var rest []store.DeadProperty
			rest, err = sent(sentNames)
			properties = append(properties, rest...)
		}
	default:
		properties, err = sent(names)
	}
	if err != nil {
		return nil, err
	}
	for _, property := range properties {
		// A row stored before names were checked would make the whole answer
		// malformed.
		if !writableXMLName(xml.Name{Space: property.NamespaceURI, Local: property.LocalName}) {
			continue
		}
		key := cleanDAVPath(property.ResourcePath)
		result[key] = append(result[key], property)
	}
	return result, nil
}

// deadPropertyPager reads one page of a dead property read
// (store.DeadPropertyRepository.ListByResourcesSelected or
// ListNamesByResources) after the property after, capped at maxBytes.
type deadPropertyPager func(ctx context.Context, after *store.DeadProperty, maxBytes int) (store.DeadPropertyPage, error)

// partitionQNames splits names, which are explicitly selected, into those in
// of and the rest, as non-nil slices: a nil selection would read every
// property.
func partitionQNames(names, of []store.QName) (in, rest []store.QName) {
	in, rest = []store.QName{}, []store.QName{}
	for _, name := range names {
		if slices.Contains(of, name) {
			in = append(in, name)
		} else {
			rest = append(rest, name)
		}
	}
	return in, rest
}

// readAllDeadProperties reads every page of a read no budget caps: one whose
// responses are not themselves the answer, or are a principal's, which
// stores no dead properties.
func readAllDeadProperties(ctx context.Context, list deadPropertyPager) ([]store.DeadProperty, error) {
	var read []store.DeadProperty
	var after *store.DeadProperty
	for {
		page, err := list(ctx, after, 0)
		if err != nil {
			return nil, err
		}
		read = append(read, page.Properties...)
		if !page.Truncated || len(page.Properties) == 0 {
			return read, nil
		}
		last := read[len(read)-1]
		after = &last
	}
}

// deadPropertyStoredReadFactor and maxDAVBodyBytes set how many stored octets
// of dead property values readSentDeadProperties may read for a run of
// responses (deadPropertyStoredReadLimit): this many per octet of answer the
// budget has left, and one request body besides. The answer is charged what
// the values render to, and the stored form can be larger: PROPPATCH stores
// every value as a standalone fragment, repeating the bindings it uses --
// the property's own default namespace included -- on every top-level child,
// where the rendered value inherits that namespace from the property element
// and declares it on none of them. The limit is a coarse bound on what is
// read, not the test of what fits.
const deadPropertyStoredReadFactor = 4

func deadPropertyStoredReadLimit(left int) int {
	if left > (math.MaxInt-int(maxDAVBodyBytes))/deadPropertyStoredReadFactor {
		return math.MaxInt
	}
	return left*deadPropertyStoredReadFactor + int(maxDAVBodyBytes)
}

// readSentDeadProperties reads the dead properties list pages, every one of
// which the answer sends -- a value, or for DAV:propname the name alone --
// charging each what it renders to in the answer against what budget has
// left. The rendered size, not the stored one, decides whether the answer
// fits (see deadPropertyStoredReadFactor), so the read goes a page at a time:
// each page is capped at the rendered octets still unspent -- and takes at
// least the next property, the one the previous page stopped before -- and
// each property is rendered before the next page is read. A page's cap
// counts each property's path, name and per-row overhead besides its value
// (store.DeadPropertyReadSize), and the store caps its rows, so many empty
// properties, or ones with long names, are read and charged a page at a
// time like large values. The read stops with errMultistatusTooLarge at the
// first property that renders past the budget, or that would take the
// octets read past deadPropertyStoredReadLimit.
//
// namesOnly reads for DAV:propname: each property is charged the empty
// element the propname propstat renders it as (renderedDeadPropertyNameSize),
// under the same abbreviated prefix, not the element a value would carry.
//
// Nothing is charged to budget itself: the responses the properties are set
// on are charged as a whole once they are finished.
func readSentDeadProperties(ctx context.Context, list deadPropertyPager, budget *multistatusByteBudget, namesOnly bool) ([]store.DeadProperty, error) {
	if budget.remaining < 0 {
		return nil, errMultistatusTooLarge
	}
	left := budget.remaining
	storedLeft := deadPropertyStoredReadLimit(left)
	refuse := func() ([]store.DeadProperty, error) {
		budget.remaining = -1
		return nil, errMultistatusTooLarge
	}
	var read []store.DeadProperty
	var after *store.DeadProperty
	// Zero would read uncapped; with nothing left, any property overflows.
	capBytes := max(min(left, storedLeft), 1)
	for {
		page, err := list(ctx, after, capBytes)
		if err != nil {
			return nil, err
		}
		for _, property := range page.Properties {
			storedLeft -= store.DeadPropertyReadSize(property)
			var rendered int
			if namesOnly {
				rendered, err = renderedDeadPropertyNameSize(property, left)
			} else {
				rendered, err = renderedDeadPropertySize(property, left)
			}
			if errors.Is(err, errMultistatusTooLarge) {
				return refuse()
			}
			if err != nil {
				return nil, err
			}
			left -= rendered
		}
		read = append(read, page.Properties...)
		if !page.Truncated {
			return read, nil
		}
		if len(page.Properties) > 0 {
			last := read[len(read)-1]
			after = &last
		}
		if page.NextSize > storedLeft {
			return refuse()
		}
		capBytes = max(min(left, storedLeft), page.NextSize, 1)
	}
}

// renderedDeadPropertySize is the octets property encodes to as a response
// carries it (XMLProperty, rawXMLValue), or errMultistatusTooLarge once that
// passes limit; the encoding is counted, not kept.
func renderedDeadPropertySize(property store.DeadProperty, limit int) (int, error) {
	counter := &budgetCounter{limit: limit}
	encoder := xml.NewEncoder(counter)
	err := encoder.Encode(XMLProperty{
		Name:  xml.Name{Space: property.NamespaceURI, Local: property.LocalName},
		Value: rawXMLValue(property.InnerXML),
	})
	if err == nil {
		err = encoder.Flush()
	}
	return counter.n, err
}

// renderedDeadPropertyNameSize is the octets property's name encodes to in a
// DAV:propname answer, an empty element under its wire name
// (propstat.MarshalXML, wirePropertyName), or errMultistatusTooLarge once
// that passes limit. A property in a namespace the answer abbreviates is
// charged its short prefix, not the xmlns declaration it would otherwise
// carry.
func renderedDeadPropertyNameSize(property store.DeadProperty, limit int) (int, error) {
	counter := &budgetCounter{limit: limit}
	encoder := xml.NewEncoder(counter)
	element := xml.StartElement{Name: wirePropertyName(xml.Name{Space: property.NamespaceURI, Local: property.LocalName})}
	err := encoder.EncodeToken(element)
	if err == nil {
		err = encoder.EncodeToken(element.End())
	}
	if err == nil {
		err = encoder.Flush()
	}
	return counter.n, err
}

// readSourceDeadProperties reads the dead properties list pages for values
// the answer does not carry as stored, a page at a time, each capped at what
// sources has left and charged what it read (store.DeadPropertyReadSize). A
// read that passes what sources has left is refused with
// errMultistatusTooLarge.
func readSourceDeadProperties(ctx context.Context, list deadPropertyPager, sources *multistatusByteBudget) ([]store.DeadProperty, error) {
	if sources.remaining < 0 {
		return nil, errMultistatusTooLarge
	}
	var read []store.DeadProperty
	var after *store.DeadProperty
	for {
		page, err := list(ctx, after, max(sources.remaining, 1))
		if err != nil {
			return nil, err
		}
		for _, property := range page.Properties {
			sources.remaining -= store.DeadPropertyReadSize(property)
		}
		read = append(read, page.Properties...)
		if !page.Truncated {
			return read, nil
		}
		if page.NextSize > sources.remaining {
			sources.remaining = -1
			return nil, errMultistatusTooLarge
		}
		if len(page.Properties) > 0 {
			last := read[len(read)-1]
			after = &last
		}
	}
}
