package dav

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// calendarAnalysis is the reading of a calendar object the handler needs once
// validateCalendarObject has accepted it: the components to check against the
// collection's own restrictions, the recurrence and attendee counts the §5.2
// limits bound, and the metadata the store indexes.
type calendarAnalysis struct {
	ComponentTypes map[string]struct{}
	Components     []calendarTopLevelComponent
	MaxAttendees   int
	MaxRRULECount  int
	HasRRULECount  bool
	Metadata       store.EventWriteMetadata
}

type calendarTopLevelComponent struct {
	Type            string
	UID             string
	UIDCount        int
	UIDEmpty        bool
	HasRecurrenceID bool
	HasDuration     bool
	Metadata        store.EventWriteMetadata
}

func analyzeICalendar(raw string) (calendarAnalysis, error) {
	lines := ical.UnfoldLines(raw)
	return analyzeUnfoldedICalendar(raw, lines, ical.NewObjectTimes(lines, sharedTimezoneOnsets, nil))
}

// analyzeUnfoldedICalendar is analyzeICalendar for a caller that already
// unfolded raw into lines, reading its dates through times, the ObjectTimes of
// those lines.
func analyzeUnfoldedICalendar(raw string, lines []string, times *ical.ObjectTimes) (calendarAnalysis, error) {
	scan := calendarScan{analysis: calendarAnalysis{ComponentTypes: make(map[string]struct{})}, times: times}
	if err := checkCalendarEnvelope(raw); err != nil {
		return scan.analysis, err
	}
	for _, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		upper := strings.ToUpper(line)
		var err error
		switch {
		case strings.HasPrefix(upper, "BEGIN:"):
			err = scan.begin(strings.TrimSpace(strings.TrimPrefix(upper, "BEGIN:")))
		case strings.HasPrefix(upper, "END:"):
			err = scan.end(strings.TrimSpace(strings.TrimPrefix(upper, "END:")))
		default:
			err = scan.property(line)
		}
		if err != nil {
			return scan.analysis, err
		}
	}
	if err := scan.finish(); err != nil {
		return scan.analysis, err
	}
	return scan.analysis, nil
}

// checkCalendarEnvelope reports whether raw, trimmed, opens and closes a
// VCALENDAR.
func checkCalendarEnvelope(raw string) error {
	upperTrimmed := strings.ToUpper(strings.TrimSpace(raw))
	if !strings.HasPrefix(upperTrimmed, "BEGIN:VCALENDAR") {
		return errors.New("missing BEGIN:VCALENDAR")
	}
	if !strings.HasSuffix(upperTrimmed, "END:VCALENDAR") {
		return errors.New("missing END:VCALENDAR")
	}
	return nil
}

// calendarScan is the state of analyzeUnfoldedICalendar's line-by-line read.
type calendarScan struct {
	analysis   calendarAnalysis
	times      *ical.ObjectTimes
	stack      []string
	current    *calendarTopLevelComponent
	attendees  int
	rootClosed bool
}

func (s *calendarScan) begin(componentType string) error {
	if componentType == "" {
		return errors.New("empty component name")
	}
	if len(s.stack) == 0 {
		if s.rootClosed || componentType != "VCALENDAR" {
			return errors.New("expected one VCALENDAR root")
		}
	} else if componentType == "VCALENDAR" {
		return errors.New("nested VCALENDAR component")
	}
	s.analysis.ComponentTypes[componentType] = struct{}{}
	s.stack = append(s.stack, componentType)
	if len(s.stack) == 2 && s.stack[0] == "VCALENDAR" && isTopLevelComponentType(componentType) {
		s.current = &calendarTopLevelComponent{Type: componentType}
		s.attendees = 0
	}
	return nil
}

func (s *calendarScan) end(componentType string) error {
	if len(s.stack) == 0 {
		return fmt.Errorf("END:%s without matching BEGIN", componentType)
	}
	if s.stack[len(s.stack)-1] != componentType {
		return fmt.Errorf("mismatched tags: BEGIN:%s ... END:%s", s.stack[len(s.stack)-1], componentType)
	}
	if s.current != nil && len(s.stack) == 2 && s.stack[0] == "VCALENDAR" && s.stack[1] == s.current.Type {
		s.analysis.Components = append(s.analysis.Components, *s.current)
		if s.attendees > s.analysis.MaxAttendees {
			s.analysis.MaxAttendees = s.attendees
		}
		s.current = nil
	}
	if len(s.stack) == 1 && componentType == "VCALENDAR" {
		s.rootClosed = true
	}
	s.stack = s.stack[:len(s.stack)-1]
	return nil
}

func (s *calendarScan) property(line string) error {
	if len(s.stack) == 0 {
		return errors.New("content outside VCALENDAR root")
	}
	name, keyPart, value, ok := splitICalendarProperty(line)
	if !ok {
		return nil
	}
	current := s.current
	if current != nil && name == "ATTENDEE" && attendeeLimitedComponent(current.Type) {
		s.attendees++
	}
	if current == nil || len(s.stack) != 2 {
		return nil
	}
	switch name {
	case "UID":
		current.UIDCount++
		uid := strings.TrimSpace(value)
		if uid == "" {
			current.UIDEmpty = true
		} else if current.UID == "" {
			current.UID = uid
		}
	case "RECURRENCE-ID":
		current.HasRecurrenceID = true
	case "DURATION":
		current.HasDuration = true
	case "RRULE":
		if recurrenceLimitedComponent(current.Type) {
			if count, ok := rruleCount(value); ok {
				s.analysis.HasRRULECount = true
				if count > s.analysis.MaxRRULECount {
					s.analysis.MaxRRULECount = count
				}
			}
		}
	}
	if current.Type == "VEVENT" {
		applyEventMetadataProperty(&current.Metadata, s.times, name, keyPart, value)
	}
	return nil
}

func (s *calendarScan) finish() error {
	if len(s.stack) != 0 {
		return fmt.Errorf("unbalanced tags: BEGIN:%s without matching END", s.stack[len(s.stack)-1])
	}
	if !s.rootClosed {
		return errors.New("missing END:VCALENDAR")
	}
	if len(s.analysis.Components) == 0 {
		return errors.New("no calendar component found (VEVENT, VTODO, VJOURNAL, or VFREEBUSY required)")
	}
	s.analysis.Components = withoutExtensionComponents(s.analysis.Components)
	s.analysis.Metadata = primaryEventMetadata(s.analysis.Components)
	applyRecurrenceMetadata(&s.analysis.Metadata, s.times)
	return nil
}

// withoutExtensionComponents drops the X- components beside an object's
// calendar components, which validateCalendarObject reads as extensions
// rather than as components of their own type. An object of nothing but X-
// components keeps them, for the collection's component set to judge.
func withoutExtensionComponents(components []calendarTopLevelComponent) []calendarTopLevelComponent {
	standard := slices.DeleteFunc(slices.Clone(components), func(component calendarTopLevelComponent) bool {
		return nonStandardICalendarName(component.Type)
	})
	if len(standard) == 0 {
		return components
	}
	return standard
}

func attendeeLimitedComponent(componentType string) bool {
	return componentType == "VEVENT" || componentType == "VTODO" || componentType == "VJOURNAL" || componentType == "VFREEBUSY"
}

func recurrenceLimitedComponent(componentType string) bool {
	return componentType == "VEVENT" || componentType == "VTODO" || componentType == "VJOURNAL"
}

func splitICalendarProperty(line string) (name, keyPart, value string, ok bool) {
	keyPart, value, ok = ical.SplitContentLine(line)
	if !ok {
		return "", "", "", false
	}
	name = keyPart
	if semicolon := strings.IndexByte(name, ';'); semicolon >= 0 {
		name = name[:semicolon]
	}
	name = strings.ToUpper(strings.TrimSpace(name))
	return name, keyPart, value, name != ""
}

func (a calendarAnalysis) uid() (string, error) {
	if len(a.Components) == 0 || a.Components[0].UIDEmpty || a.Components[0].UIDCount == 0 || a.Components[0].UID == "" {
		return "", errors.New("no UID property found in calendar data")
	}
	return a.Components[0].UID, nil
}
