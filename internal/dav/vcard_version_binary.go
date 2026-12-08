package dav

import (
	"regexp"
	"strings"
)

// vCard 3.0 names a binary property's format with a TYPE parameter; vCard 4.0
// carries the same payload in a data: URI, so the two have to be mapped onto
// each other in both directions.
var vcardBinaryMediaTypes = map[string]string{
	"JPEG":  "image/jpeg",
	"JPG":   "image/jpeg",
	"PNG":   "image/png",
	"GIF":   "image/gif",
	"BMP":   "image/bmp",
	"TIFF":  "image/tiff",
	"WEBP":  "image/webp",
	"SVG":   "image/svg+xml",
	"MP3":   "audio/mpeg",
	"MPEG":  "audio/mpeg",
	"WAVE":  "audio/wav",
	"WAV":   "audio/wav",
	"AIFF":  "audio/aiff",
	"OGG":   "audio/ogg",
	"PGP":   "application/pgp-keys",
	"X509":  "application/x-x509-ca-cert",
	"PKCS7": "application/pkcs7-mime",
}

// The canonical vCard 3.0 TYPE value for a media type, kept separate from the
// table above because that one carries aliases and inverting it would not be
// deterministic.
var vcardBinaryTypeParams = map[string]string{
	"image/jpeg":                 "JPEG",
	"image/png":                  "PNG",
	"image/gif":                  "GIF",
	"image/bmp":                  "BMP",
	"image/tiff":                 "TIFF",
	"image/webp":                 "WEBP",
	"image/svg+xml":              "SVG",
	"audio/mpeg":                 "MP3",
	"audio/wav":                  "WAVE",
	"audio/aiff":                 "AIFF",
	"audio/ogg":                  "OGG",
	"application/pgp-keys":       "PGP",
	"application/x-x509-ca-cert": "X509",
	"application/pkcs7-mime":     "PKCS7",
}

var vcardBinaryProperties = map[string]struct{}{
	"PHOTO": {},
	"LOGO":  {},
	"SOUND": {},
	"KEY":   {},
}

// upgradeBinaryValue rewrites an inline vCard 3.0 binary value as the data: URI
// vCard 4.0 requires.
func upgradeBinaryValue(line *vcardLine, name string) {
	if _, binary := vcardBinaryProperties[name]; !binary {
		return
	}
	if !line.hasParamValue("ENCODING", "B") && !line.hasParamValue("ENCODING", "BASE64") {
		// A reference is the only form RFC 6350 has, so its label is redundant.
		line.removeParamValues("VALUE", "uri")
		return
	}
	mediaType, typeValue := vcardMediaTypeFor(line, name)
	line.removeParams("ENCODING", "MEDIATYPE")
	if typeValue != "" {
		line.removeParamValues("TYPE", typeValue)
	}
	line.removeParams("VALUE")
	line.value = "data:" + mediaType + ";base64," + withoutBase64Whitespace(line.value)
}

// withoutBase64Whitespace drops every white space character from an inline
// base64 value, such as the indentation a folded value keeps after unfolding,
// which a data: URI may not hold (RFC 2397).
func withoutBase64Whitespace(value string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n':
			return -1
		}
		return r
	}, value)
}

// downgradeBinaryValue unpacks a vCard 4.0 data: URI into the inline base64
// value and TYPE parameter vCard 3.0 uses.
func downgradeBinaryValue(line *vcardLine, name string) {
	if _, binary := vcardBinaryProperties[name]; !binary {
		return
	}
	if !strings.HasPrefix(strings.ToLower(line.value), "data:") {
		markVCardURIValue(line)
		return
	}
	header, data, found := strings.Cut(line.value[len("data:"):], ",")
	if !found {
		markVCardURIValue(line)
		return
	}
	// RFC 6350 erratum 3845 escapes the comma like any comma in a text value.
	header = strings.TrimSuffix(header, `\`)
	if !strings.HasSuffix(strings.ToLower(header), ";base64") {
		// Only base64 payloads can be expressed as a vCard 3.0 inline value;
		// the rest stay the URI they already are.
		markVCardURIValue(line)
		return
	}
	// RFC 2397 lets parameters such as a file name follow the media type.
	mediaType, _, _ := strings.Cut(header[:len(header)-len(";base64")], ";")
	line.value = data
	line.removeParams("VALUE", "MEDIATYPE")
	line.setParamValues("ENCODING", []string{"b"})
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	if typeValue, ok := vcardBinaryTypeParams[mediaType]; ok {
		line.setParamValues("TYPE", append(line.paramValues("TYPE"), typeValue))
	} else if vcardMediaType.MatchString(mediaType) {
		// A format vCard 3.0 has no name for keeps its media type, which the
		// upgrade reads back, rather than leaving the payload untyped.
		line.setParamValues("TYPE", append(line.paramValues("TYPE"), mediaType))
	}
}

// vcardURIValue matches a value written as a URI, which is the only shape that
// may be labelled VALUE=uri.
var vcardURIValue = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:`)

// markVCardURIValue labels a binary property that carries a URI rather than a
// payload. RFC 2426 Section 4 defaults PHOTO, LOGO, SOUND and KEY to an inline
// binary value, so a vCard 3.0 client reading an unlabelled "https://..." reads
// it as a corrupt image -- while RFC 6350 made the URI the only form, which is
// why nothing in the 4.0 card had to say so.
func markVCardURIValue(line *vcardLine) {
	if !vcardURIValue.MatchString(line.value) {
		return
	}
	line.setParamValues("VALUE", []string{"uri"})
}

// vcardMediaTypeFor resolves the media type of an inline vCard 3.0 binary
// value, returning it with the TYPE value it came from so the caller can drop
// that value from the converted line. A TYPE naming a known format wins over
// one that is a media type already, and both win over a guess from a bare
// name, whatever order the TYPE values are written in.
func vcardMediaTypeFor(line *vcardLine, name string) (mediaType, typeValue string) {
	if values := line.paramValues("MEDIATYPE"); len(values) > 0 {
		if candidate := strings.ToLower(strings.TrimSpace(values[0])); vcardMediaType.MatchString(candidate) {
			return candidate, ""
		}
	}
	types := line.paramValues("TYPE")
	for _, value := range types {
		if known, ok := vcardBinaryMediaTypes[strings.ToUpper(value)]; ok {
			return known, value
		}
	}
	// Some clients write the whole media type as the TYPE value.
	for _, value := range types {
		if candidate := strings.ToLower(value); strings.Contains(candidate, "/") && vcardMediaType.MatchString(candidate) {
			return candidate, value
		}
	}
	prefix := "application/"
	switch name {
	case "PHOTO", "LOGO":
		prefix = "image/"
	case "SOUND":
		prefix = "audio/"
	}
	for _, value := range types {
		if strings.EqualFold(value, "HOME") || strings.EqualFold(value, "WORK") {
			continue
		}
		if candidate := prefix + strings.ToLower(value); vcardMediaType.MatchString(candidate) {
			return candidate, value
		}
	}
	return "application/octet-stream", ""
}

// vcardMediaType matches a media type without parameters (RFC 6838 Section
// 4.2). A data: URI header may carry parameters (RFC 2397), but a TYPE or
// MEDIATYPE value holding ";" or "," is a misread parameter list more often
// than a media type, so only the bare form is written into one.
var vcardMediaType = regexp.MustCompile(`^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*$`)
