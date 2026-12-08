package dav

import (
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// primaryEventMetadata is the metadata of the VEVENT the store indexes the
// object by, its end the one ical.StoredEventEnd stores.
func primaryEventMetadata(components []calendarTopLevelComponent) store.EventWriteMetadata {
	var primary *calendarTopLevelComponent
	for i := range components {
		component := &components[i]
		if component.Type != "VEVENT" {
			continue
		}
		if primary == nil {
			primary = component
		}
		if !component.HasRecurrenceID {
			primary = component
			break
		}
	}
	if primary == nil {
		return store.EventWriteMetadata{}
	}
	metadata := primary.Metadata
	metadata.DTEnd = ical.StoredEventEnd(metadata.DTStart, metadata.AllDay, metadata.DTEnd, primary.HasDuration)
	return metadata
}

func rruleCount(rule string) (int, bool) {
	value, ok := ical.RRuleParam(rule, "COUNT")
	if !ok {
		return 0, false
	}
	count, err := strconv.Atoi(value)
	return count, err == nil
}

// applyEventMetadataProperty records one property of a VEVENT in its metadata,
// reading dates through times so the stored instants are the ones the reports
// match the event at.
func applyEventMetadataProperty(metadata *store.EventWriteMetadata, times *ical.ObjectTimes, name, keyPart, value string) {
	switch name {
	case "SUMMARY":
		if metadata.Summary == nil {
			metadata.Summary = stringPtr(ical.UnescapeText(value))
		}
	case "DESCRIPTION":
		if metadata.Description == nil {
			metadata.Description = stringPtr(ical.UnescapeText(value))
		}
	case "LOCATION":
		if metadata.Location == nil {
			metadata.Location = stringPtr(ical.UnescapeText(value))
		}
	case "DTSTART":
		if metadata.DTStart == nil {
			parsed, ok := times.ResolvePropertyTime(keyPart, value)
			if !ok {
				return
			}
			metadata.DTStart = &parsed
			metadata.AllDay = len(strings.TrimSpace(value)) == len(ical.DateLayout) || ical.PropertyParamEquals(keyPart, "VALUE", "DATE")
		}
	case "DTEND":
		if metadata.DTEnd == nil {
			parsed, ok := times.ResolvePropertyTime(keyPart, value)
			if !ok {
				return
			}
			metadata.DTEnd = &parsed
		}
	}
}

func applyRecurrenceMetadata(metadata *store.EventWriteMetadata, times *ical.ObjectTimes) {
	bounds := ical.ConservativeRecurrenceBoundsOf(times)
	if !bounds.Recurring {
		return
	}
	metadata.RecurrenceStart = bounds.Start
	metadata.RecurrenceUntil = bounds.Until
	if bounds.StartUnknown {
		value := ical.RecurrenceStartSentinel
		metadata.RecurrenceStart = &value
	}
	if bounds.UntilUnknown {
		value := ical.RecurrenceUntilSentinel
		metadata.RecurrenceUntil = &value
	}
}
