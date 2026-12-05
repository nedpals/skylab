package bodyparse

import (
	"encoding/json"
	"errors"
	"net/http"
)

var ErrInvalidHeader = errors.New("invalid content header")
var ErrInvalidBody = errors.New("invalid body")

func FromJSONMap(req *http.Request) (data map[string]any, err error) {
	rawData, err := FromJSON(req)
	if err != nil {
		return nil, err
	}

	mapData, ok := rawData.(map[string]any)
	if !ok {
		return nil, ErrInvalidBody
	}

	return mapData, nil
}

func FromJSON(req *http.Request) (data any, err error) {
	if req.Header.Get("Content-Type") != "application/json" {
		return nil, ErrInvalidHeader
	}

	var decoded any

	if err := json.NewDecoder(req.Body).Decode(&decoded); err != nil {
		return nil, ErrInvalidBody
	}

	return decoded, nil
}
