package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kelseyhightower/envconfig"
)
import "github.com/nats-io/nats.go"

type Config struct {
	URL              string // NATS URL
	SubscribeSubject string // Which subject should worker subscribe to
	PublishSubject   string // What is the default Subject for publishing messages?
	Queue            string // Which Queue group should this worker take part of?
	StreamName       string // Stream Name that will be used
	Threads          int    // How many worker threads
	Logger           *log.Logger

	PerMessageTimeout    time.Duration // Max time a worker can work on a message. Forever is 0s
	RedeliveryDelay      time.Duration // Time for redelivery of message if error from worker
	DeduplicationEnabled bool          // If enabled, uses DeduplicationPrefix + meta.CorrelationId as MsgId
	DeduplicationPrefix  string
	Durable              string // Durable consumer name

	AckWait       time.Duration // How long to wait for an ack
	MaxAckPending int           // default 1024
}

const (
	HdrCorrelationId = "correlation_id"
	HdrSchema        = "schema"
	HdrTraceParent   = "trace_parent"
)

type Helper struct {
	NatsClient      *nats.Conn
	JetStreamClient *nats.JetStreamContext
}
type Meta struct {
	CorrelationId string
	Schema        string
	TraceParent   string
	Headers       nats.Header
}

func (cfg Config) withDefaults() Config {
	return cfg
}

type FunctionHandlerType[T_in any, T_out any] func(ctx context.Context, in T_in, meta Meta, helper *Helper) (out *T_out, err error)

type PublisherFunctionType func(ctx context.Context, helper *Helper) error

func PubRunner(cfg *Config, publisherFunc PublisherFunctionType) error {
	c := cfg.withDefaults()
	nc, err := nats.Connect(c.URL)
	if err != nil {
		return fmt.Errorf("PubRunner: failed to connect to nats, reason: %v", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		return fmt.Errorf("PubRunner: failed to get JetStream, reason: %v", err)
	}

	helper := &Helper{
		NatsClient:      nc,
		JetStreamClient: &js,
	}
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go publisherFunc(ctx, helper)

	waitForSignal(c.Logger)

	return nil
}

// PubSubRunner will subscribe to a topic and execute the handlerFunc with the message unmarshalled
func PubSubRunner[T_in any, T_out any](cfg *Config, handlerFunc FunctionHandlerType[T_in, T_out]) error {
	c := cfg.withDefaults()

	// Connect to NATS
	nc, err := nats.Connect(c.URL)
	if err != nil {
		return fmt.Errorf("PubSubRunner: failed to connect to nats server, reason: %v", err)
	}
	defer nc.Drain()

	// Create JetStream Context
	js, err := nc.JetStream()
	if err != nil {
		return fmt.Errorf("PubSubRunner: failed to create jetstream context, reason: %v", err)
	}

	if c.SubscribeSubject == "" {
		return fmt.Errorf("PubSubRunner: SubscribeTopic must be provided")
	}

	// Set up JetStream
	streamCfg := &nats.StreamConfig{
		Name:     "PIPELINE",
		Subjects: []string{"pipeline.>"},
		Storage:  nats.FileStorage,
		Replicas: 1,
		MaxAge:   7 * 24 * time.Hour,
	}
	_, err = js.StreamInfo(streamCfg.Name)
	if err != nil {
		if err == nats.ErrStreamNotFound {
			_, err = js.AddStream(streamCfg)
			if err != nil {
				c.Logger.Printf("PubSubRunner: failed to create Stream, reason: %v", err)
				return err
			}
		}
	}

	// Set up Helper
	helper := &Helper{
		NatsClient:      nc,
		JetStreamClient: &js,
	}

	// Handler function
	handler := func(msg *nats.Msg) {
		fmt.Println("Got message")
		var in T_in
		err := json.Unmarshal(msg.Data, &in)
		if err != nil {
			c.Logger.Printf("nats handler: could not parse input: %v", err)
			_ = msg.Ack() // Drop bad
		}

		meta := Meta{
			CorrelationId: msg.Header.Get(HdrCorrelationId),
			Schema:        msg.Header.Get(HdrSchema),
			TraceParent:   msg.Header.Get(HdrTraceParent),
			Headers:       msg.Header,
		}

		ctx := context.Background()
		var cancel context.CancelFunc
		if c.PerMessageTimeout > 0 {
			ctx, cancel = context.WithTimeout(ctx, c.PerMessageTimeout)
		} else {
			ctx, cancel = context.WithCancel(ctx)
		}
		defer cancel()

		// Call user handler
		out, err := handlerFunc(ctx, in, meta, helper)
		if err != nil {
			_ = msg.NakWithDelay(c.RedeliveryDelay)
			c.Logger.Printf("nats handler: error from worker while handling message: %v", err)
			return
		}

		if err := msg.Ack(); err != nil {
			_ = msg.NakWithDelay(c.RedeliveryDelay)
			c.Logger.Printf("nats handler: could not ack: %v", err)
		}

		if out == nil {
			return
		}

		// Publish
		data, err := json.Marshal(out)
		if err != nil {
			c.Logger.Printf("nats handler: could not unmarshal output from worker: %v", err)
		}
		newMsg := nats.NewMsg(c.PublishSubject)
		newMsg.Data = data

		if meta.CorrelationId != "" {
			newMsg.Header.Add(HdrCorrelationId, meta.CorrelationId)
		}
		if meta.TraceParent != "" {
			newMsg.Header.Set(HdrTraceParent, meta.TraceParent)
		}

		// Use DeduplicationPrefix and CorrelationId as MsgId if deduplication is enabled
		if c.DeduplicationEnabled && meta.CorrelationId != "" {
			newMsg.Header.Set(nats.MsgIdHdr, c.DeduplicationPrefix+":"+meta.CorrelationId)
		}
	}

	if c.Queue == "" {
		_, err := js.Subscribe(c.SubscribeSubject, handler)
		if err != nil {
			fmt.Printf("PubSubRunner: failed to subscribe to subject %s, reason %v", c.SubscribeSubject, err)
		}
	}

	_, err = js.QueueSubscribe(c.SubscribeSubject, c.Queue, handler, nats.Durable(c.Durable), nats.ManualAck(), nats.AckWait(c.AckWait), nats.MaxAckPending(c.MaxAckPending))
	if err != nil {
		return fmt.Errorf("PubSubRunner: failed to subscribe to subject %s, reason %v", c.SubscribeSubject, err)
	}
	c.Logger.Printf("PubSubRunner: subscribed to subject")
	waitForSignal(c.Logger)
	return nil
}

func waitForSignal(logger *log.Logger) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGKILL)
	<-sigChan
	logger.Println("shutdown signal received")
}

type PipelineInterface interface {
	On(subject string)
	getQueueName() string
	getDurableName() string
	connect()
	hasConnected() bool
}
type Pipeline struct {
	Name string // Name of tool that is running, used to generate Queue and Durable name

	//
	logger       *log.Logger
	config       EnvConfig
	streamConfig *nats.StreamConfig
	nc           *nats.Conn
	js           nats.JetStreamContext
}

func (p *Pipeline) connect() error {
	nc, err := nats.Connect(p.config.URL)
	if err != nil {
		p.logger.Printf("PubSubRunner: failed to connect to nats, reason: %v", err)
		return fmt.Errorf("failed to connect to nats, reason: %v", err)
	}
	p.nc = nc
	js, err := nc.JetStream()
	if err != nil {
		p.logger.Printf("PubSubRunner: failed to get JetStream, reason: %v", err)
		return fmt.Errorf("failed to get JetStream, reason: %v", err)
	}
	p.js = js

	// Set up JetStream
	streamCfg := &nats.StreamConfig{
		Name:     "PIPELINE",
		Subjects: []string{"pipeline.>"},
		Storage:  nats.FileStorage,
		Replicas: 1,
		MaxAge:   7 * 24 * time.Hour,
	}
	_, err = js.StreamInfo(streamCfg.Name)
	if err != nil {
		if errors.Is(err, nats.ErrStreamNotFound) {
			_, err = js.AddStream(streamCfg)
			if err != nil {
				p.logger.Printf("PubSubRunner: failed to create Stream, reason: %v", err)
				return fmt.Errorf("failed to create Stream, reason: %v", err)
			}
		}
	}
	return nil
}

func (p *Pipeline) hasConnected() bool {
	return p.nc != nil && p.js != nil
}

type CallbackFunctionType[T_in any, T_out any] func(ctx context.Context, in T_in, meta Meta, helper *Helper) (out *T_out, err error)

func (p *Pipeline) On(subject string, callback FunctionHandlerType[any, any], inputType any) error {

	_, err := p.js.QueueSubscribe(subject, p.getQueueName(), func(msg *nats.Msg) {
		fmt.Println("Got message")
		var in any
		err := json.Unmarshal(msg.Data, &in)
	}, nats.Durable(p.getDurableName()), nats.ManualAck(), nats.AckWait(p.config.AckWait), nats.MaxAckPending(p.config.MaxAckPending))
	if err != nil {
		return fmt.Errorf("failed to subscribe to subject %s, reason %v", subject, err)
	}
	if !p.hasConnected() {
		err := p.connect()
		if err != nil {
			return fmt.Errorf("failed to connect to nats, reason: %v", err)
		}
	}

	return nil
}
func (p *Pipeline) getQueueName() string {
	return fmt.Sprintf("queue-%s", p.Name)
}
func (p *Pipeline) getDurableName() string {
	return fmt.Sprintf("durable-%s", p.Name)
}

func NewFromEnv(name string, logger *log.Logger) (Pipeline, error) {
	envConfig := &EnvConfig{}
	err := envconfig.Process("NATS", &envConfig)
	if err != nil {
		return Pipeline{}, err
	}

	if envConfig.PublishSubject == "" && envConfig.SubscribeSubject == "" {
		return Pipeline{}, fmt.Errorf("need publish or subscribe subject")
	}
	streamConfig := nats.StreamConfig{
		Name:     "PIPELINE_STREAM",
		Subjects: []string{"pipeline.>"},
		Storage:  nats.FileStorage,
		Replicas: 1,
		MaxAge:   7 * 24 * time.Hour,
	}
	pl := Pipeline{
		Name:   name,
		logger: logger,

		config:       *envConfig,
		streamConfig: &streamConfig,
	}
	return pl, nil

}
