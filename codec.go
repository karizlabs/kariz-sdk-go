package kariz

import (
	"encoding/json"
	"fmt"
	"strings"
)

// MaxPayloadBytes is the largest message body the SDK sends.
const MaxPayloadBytes = 5_000_000

// encode converts data to a payload and content type.
// []byte and string are sent as-is; everything else is encoded as JSON.
func encode(data any) ([]byte, string, error) {
	var payload []byte
	var contentType string
	switch value := data.(type) {
	case []byte:
		payload, contentType = value, "application/octet-stream"
	case string:
		payload, contentType = []byte(value), "text/plain; charset=utf-8"
	default:
		encoded, err := json.Marshal(data)
		if err != nil {
			return nil, "", &Error{Code: CodeInvalidArgument, Message: "data cannot be converted to JSON", Cause: err}
		}
		payload, contentType = encoded, "application/json"
	}
	if len(payload) > MaxPayloadBytes {
		return nil, "", &Error{
			Code:    CodePayloadTooLarge,
			Message: fmt.Sprintf("payload is %d bytes, the limit is %d", len(payload), MaxPayloadBytes),
		}
	}
	return payload, contentType, nil
}

// decode parses payload according to contentType: JSON values are decoded,
// text/* becomes a string, and anything else stays raw bytes.
func decode(payload []byte, contentType string) (any, error) {
	mediaType := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	if mediaType == "application/json" || strings.HasSuffix(mediaType, "+json") {
		var value any
		if err := json.Unmarshal(payload, &value); err != nil {
			return nil, err
		}
		return value, nil
	}
	if strings.HasPrefix(mediaType, "text/") {
		return string(payload), nil
	}
	return payload, nil
}
