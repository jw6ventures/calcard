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
	analysis := calendarAnalysis{ComponentTypes: make(map[string]struct{})}
	trimmed := strings.TrimSpace(raw)
	upperTrimmed := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upperTrimmed, "BEGIN:VCALENDAR") {
		return analysis, errors.New("missing BEGIN:VCALENDAR")
	}
	if !strings.HasSuffix(upperTrimmed, "END:VCALENDAR") {
		return analysis, errors.New("missing END:VCALENDAR")
	}

	var stack []string
	var current *calendarTopLevelComponent
	currentAttendees := 0
	rootClosed := false
	for _, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		upper := strings.ToUpper(line)
		if strings.HasPrefix(upper, "BEGIN:") {
			componentType := strings.TrimSpace(strings.TrimPrefix(upper, "BEGIN:"))
			if componentType == "" {
				return analysis, errors.New("empty component name")
			}
			if len(stack) == 0 {
				if rootClosed || componentType != "VCALENDAR" {
					return analysis, errors.New("expected one VCALENDAR root")
				}
			} else if componentType == "VCALENDAR" {
				return analysis, errors.New("nested VCALENDAR component")
			}
			analysis.ComponentTypes[componentType] = struct{}{}
			stack = append(stack, componentType)
			if len(stack) == 2 && stack[0] == "VCALENDAR" && isTopLevelComponentType(componentType) {
				current = &calendarTopLevelComponent{Type: componentType}
				currentAttendees = 0
			}
			continue
		}
		if strings.HasPrefix(upper, "END:") {
			componentType := strings.TrimSpace(strings.TrimPrefix(upper, "END:"))
			if len(stack) == 0 {
				return analysis, fmt.Errorf("END:%s without matching BEGIN", componentType)
			}
			if stack[len(stack)-1] != componentType {
				return analysis, fmt.Errorf("mismatched tags: BEGIN:%s ... END:%s", stack[len(stack)-1], componentType)
			}
			if current != nil && len(stack) == 2 && stack[0] == "VCALENDAR" && stack[1] == current.Type {
				analysis.Components = append(analysis.Components, *current)
				if currentAttendees > analysis.MaxAttendees {
					analysis.MaxAttendees = currentAttendees
				}
				current = nil
			}
			if len(stack) == 1 && componentType == "VCALENDAR" {
				rootClosed = true
			}
			stack = stack[:len(stack)-1]
			continue
		}
		if len(stack) == 0 {
			return analysis, errors.New("content outside VCALENDAR root")
		}
		name, keyPart, value, ok := splitICalendarProperty(line)
		if !ok {
			continue
		}
		if current != nil && name == "ATTENDEE" && attendeeLimitedComponent(current.Type) {
			currentAttendees++
		}
		if current != nil && len(stack) == 2 {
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
						analysis.HasRRULECount = true
						if count > analysis.MaxRRULECount {
							analysis.MaxRRULECount = count
						}
					}
				}
			}
			if current.Type == "VEVENT" {
				applyEventMetadataProperty(&current.Metadata, times, name, keyPart, value)
			}
		}
	}
	if len(stack) != 0 {
		return analysis, fmt.Errorf("unbalanced tags: BEGIN:%s without matching END", stack[len(stack)-1])
	}
	if !rootClosed {
		return analysis, errors.New("missing END:VCALENDAR")
	}
	if len(analysis.Components) == 0 {
		return analysis, errors.New("no calendar component found (VEVENT, VTODO, VJOURNAL, or VFREEBUSY required)")
	}
	analysis.Components = withoutExtensionComponents(analysis.Components)
	analysis.Metadata = primaryEventMetadata(analysis.Components)
	applyRecurrenceMetadata(&analysis.Metadata, times)
	return analysis, nil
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
