package respond

import "net/http"

func Error(w http.ResponseWriter, err error, statusCode ...int) error {
	finalStatusCode := http.StatusInternalServerError
	if len(statusCode) != 0 {
		finalStatusCode = statusCode[0]
	}

	return Message(w, finalStatusCode, err.Error())
}