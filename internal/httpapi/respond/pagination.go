package respond

import "net/http"

type Pagination[T any] struct {
	// TODO: page
	Data []T
}

func Paginate[T any](w http.ResponseWriter, statusCode int, data []T) error {
	return JSON(w, statusCode, Pagination[T]{
		Data: data,
	})
}
