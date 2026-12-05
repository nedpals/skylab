package booking

import "github.com/nedpals/skylab/internal/kafka"

type Service struct {
	bookingRepo *Repository
	producer    *kafka.EventProducer
}

func NewService(bookingRepo *Repository, producer *kafka.EventProducer) *Service {
	return &Service{
		bookingRepo: bookingRepo,
		producer:    producer,
	}
}
