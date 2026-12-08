package dav

import (
	"sync"

	"github.com/jw6ventures/calcard/internal/ical"
)

// submittedZones is what the VTIMEZONEs of one parsed object define, so a
// value naming a TZID finds its definition without walking the object, and
// the definition is read once however many values name it.
type submittedZones struct {
	// timezones is the VTIMEZONE each TZID names, the first whose TZID it
	// is. It is nil for a definition the server wrote for a zone the host
	// defines, as hostGeneratedTimezone recognises it: that speaks for the
	// host's database, which answers for the TZID instead, so no reading of
	// the object depends on the years the definition was generated for or on
	// the tzdata release it was generated from.
	timezones map[string]*icalNode
	// work is what every definition's rules may cost to walk where the
	// shared listings do not answer them, for as long as the parse is read.
	work *ical.ObservanceWork
	// observances is the reading of each TZID asked for so far, guarded by mu.
	mu          sync.Mutex
	observances map[string]*ical.IndexedTimezoneObservances
}

// submittedZones returns root's zones, reading its VTIMEZONEs the first time.
func (root *icalNode) submittedZones() *submittedZones {
	if root.root == nil {
		// A tree that was not parsed has nowhere to keep them.
		return readSubmittedZones(root, nil)
	}
	root.root.zonesOnce.Do(func() { root.root.zones = readSubmittedZones(root, root.root.requestWork) })
	return root.root.zones
}

// drawOn has the reading of root's zones, a parsed object's, draw on pool, the
// budget of the request it answers. It is called before the tree is first read.
func (root *icalNode) drawOn(pool *ical.RequestWork) {
	if root.root != nil {
		root.root.requestWork = pool
	}
}

func readSubmittedZones(root *icalNode, pool *ical.RequestWork) *submittedZones {
	zones := &submittedZones{
		timezones:   make(map[string]*icalNode),
		work:        ical.NewObservanceWork(pool),
		observances: make(map[string]*ical.IndexedTimezoneObservances),
	}
	// An unescaped TZID names its VTIMEZONE before a spelling as written
	// does, as ical.TimezoneComponent.Names orders them.
	for _, name := range []func(*icalNode) string{timezoneID, timezoneWrittenID} {
		for _, child := range root.children {
			if child.name != "VTIMEZONE" {
				continue
			}
			tzid := name(child)
			if _, earlier := zones.timezones[tzid]; earlier {
				continue
			}
			if hostGeneratedTimezone(child) {
				zones.timezones[tzid] = nil
				continue
			}
			zones.timezones[tzid] = child
		}
	}
	return zones
}

// submittedTimezoneObservances reads the observances of the VTIMEZONE the
// object ships for tzid. ok is false when it ships none, or one this cannot
// read, per ical.ReadTimezoneObservances.
func submittedTimezoneObservances(root *icalNode, tzid string) (*ical.IndexedTimezoneObservances, bool) {
	if root == nil {
		return nil, false
	}
	zones := root.submittedZones()
	zones.mu.Lock()
	defer zones.mu.Unlock()
	if observances, read := zones.observances[tzid]; read {
		return observances, observances != nil
	}
	observances, ok := readSubmittedTimezone(zones.timezones[tzid])
	var indexed *ical.IndexedTimezoneObservances
	if ok {
		indexed = ical.IndexTimezoneObservances(observances, zones.work)
	}
	zones.observances[tzid] = indexed
	return indexed, ok
}

// readSubmittedTimezone reads the observances of timezone, or none when
// timezone is nil.
func readSubmittedTimezone(timezone *icalNode) (ical.TimezoneObservances, bool) {
	if timezone == nil {
		return nil, false
	}
	// One backing array holds every observance's lines.
	count, lines := 0, 0
	for _, node := range timezone.children {
		if node.name == "STANDARD" || node.name == "DAYLIGHT" {
			count++
			lines += len(node.properties)
		}
	}
	components := make([][]ical.PropertyValue, 0, count)
	properties := make([]ical.PropertyValue, 0, lines)
	for _, node := range timezone.children {
		if node.name != "STANDARD" && node.name != "DAYLIGHT" {
			continue
		}
		first := len(properties)
		for _, property := range node.properties {
			properties = append(properties, ical.PropertyValue{KeyPart: property.keyPart, Value: property.value})
		}
		components = append(components, properties[first:len(properties):len(properties)])
	}
	return ical.ReadTimezoneObservances(components)
}

// hostGeneratedTimezone reports whether the server wrote a VTIMEZONE from the
// host's database for a zone the host defines: whether it carries
// ical.HostDefinitionProperty marked TRUE (ical.HostDefinitionMarked) or has
// the shape ical.V11GeneratedDefinition recognises, as ical.TimezoneComponents
// decides for the same component.
func hostGeneratedTimezone(timezone *icalNode) bool {
	if _, known := ical.HostLocation(timezoneID(timezone)); !known {
		return false
	}
	for _, property := range timezone.properties {
		if property.name == ical.HostDefinitionProperty && ical.HostDefinitionMarked(property.value) {
			return true
		}
	}
	return v11GeneratedTimezone(timezone)
}

// v11GeneratedTimezone writes a VTIMEZONE back as content lines, its
// properties ahead of its components, for ical.V11GeneratedDefinition. Only a
// definition with one property of its own and observances holding no
// components can have that shape.
func v11GeneratedTimezone(timezone *icalNode) bool {
	if len(timezone.properties) != 1 {
		return false
	}
	lines := make([]string, 0, 3+6*len(timezone.children))
	lines = append(lines, "BEGIN:VTIMEZONE", timezone.properties[0].keyPart+":"+timezone.properties[0].value)
	for _, observance := range timezone.children {
		if len(observance.children) > 0 {
			return false
		}
		lines = append(lines, "BEGIN:"+observance.name)
		for _, property := range observance.properties {
			lines = append(lines, property.keyPart+":"+property.value)
		}
		lines = append(lines, "END:"+observance.name)
	}
	return ical.V11GeneratedDefinition(append(lines, "END:VTIMEZONE"))
}
