package bodyparse

import (
	"encoding/json"
	"errors"
	"mime"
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

func assertContentType(req *http.Request, expectedContentType string) error {
	contentType, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil {
		return ErrInvalidHeader
	}

	if contentType != expectedContentType {
		return ErrInvalidHeader
	}

	return nil
}

func FromJSON(req *http.Request) (any, error) {
	if err := assertContentType(req, "application/json"); err != nil {
		return nil, err
	}
	return ToStruct[any](req)
}

func ToStruct[T any](req *http.Request) (*T, error) {
	if err := assertContentType(req, "application/json"); err != nil {
		return nil, err
	}

	var decoded T

	if err := json.NewDecoder(req.Body).Decode(&decoded); err != nil {
		return nil, ErrInvalidBody
	}

	return &decoded, nil
}
