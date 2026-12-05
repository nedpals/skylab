package respond

import (
	"encoding/json"
	"net/http"
)

type MessageResponse struct {
	Message string `json:"message"`
}

func Message(w http.ResponseWriter, statusCode int, message string) error {
	return JSON(w, statusCode, MessageResponse{
		Message: message,
	})
}

func Status(w http.ResponseWriter, statusCode int) error {
	return Message(w, statusCode, http.StatusText(statusCode))
}

func JSON(w http.ResponseWriter, statusCode int, payload any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	return json.NewEncoder(w).Encode(payload)
}
