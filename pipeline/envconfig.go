package pipeline

import (
	"time"
)

// EnvConfig used used to configure the Pipeline function with sane defaults.
type EnvConfig struct {
	URL     string `envconfig:"URL" required:"true"`
	Threads int    `envconfig:"THREADS" required:"false" default:"1"`

	SubscribeSubject string `envconfig:"SUBSCRIBE_SUBJECT" required:"false"`
	PublishSubject   string `envconfig:"PUBLISH_SUBJECT" required:"false"`

	AckWait           time.Duration `envconfig:"ACK_WAIT" required:"false" default:"30s"`
	MaxAckPending     int           `envconfig:"MAX_ACK_PENDING" required:"false" default:"1024"`
	RedeliveryDelay   int           `envconfig:"REDELIVERY_DELAY" required:"false"`
	PerMessageTimeout time.Duration `envconfig:"PER_MESSAGE_TIMEOUT" required:"false" default:"0s"`

	Durable    string `envconfig:"DURABLE_NAME" required:"false" default:""`
	Queue      string `envconfig:"QUEUE_NAME" required:"false" default:""`
	StreamName string `envconfig:"STREAM_NAME" required:"false" default:"PIPELINE"`

	DeduplicationEnabled bool   `envconfig:"DEDUP_ENABLED" required:"false" default:"false"`
	DeduplicationPrefix  string `envconfig:"DEDUP_PREFIX" required:"false" default:""`
}
