package kafka

import "github.com/twmb/franz-go/pkg/kgo"

type Topic string

type Record kgo.Record

func EventIDFromRecord(record *Record) (string, bool) {
	for _, header := range record.Headers {
		if header.Key == "event_id" {
			return string(header.Value), true
		}
	}
	return "", false
}
