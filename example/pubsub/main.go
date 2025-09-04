package main

import (
	"context"
	"fmt"
	"github.com/elnerd/nats-pipeline-function/pipeline"
	"log"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

type InputType struct {
	Hello string `json:"name"`
}
type OutputType struct {
	Bye string `json:"name"`
}

// type FunctionHandlerType[T_in any, T_out any] func(ctx context.Context, in T_in, meta Meta, helper *Helper) (out T_out, err error)
func myHandler(ctx context.Context, in InputType, meta pipeline.Meta, helper *pipeline.Helper) (*OutputType, error) {
	out := OutputType{}

	out.Bye = in.Hello
	return &out, nil
}

func main() {
	opts := &server.Options{}
	opts.Port = 4222
	opts.JetStream = true

	ns, err := server.NewServer(opts)
	if err != nil {
		log.Fatal(err)
	}

	go ns.Start()

	if !ns.ReadyForConnections(4 * 1e9) {
		log.Fatal("NATS server failed to start")
	}
	defer ns.Shutdown()

	logger := log.Default()

	cfg := pipeline.Config{
		URL:                  ns.ClientURL(),
		SubscribeSubject:     "pipeline.test.in",
		PublishSubject:       "pipeline.test.out",
		Queue:                "queue-group",
		StreamName:           "PIPELINE",
		Threads:              0,
		Logger:               logger,
		PerMessageTimeout:    15 * time.Second,
		RedeliveryDelay:      15 * time.Second,
		DeduplicationEnabled: true,
		DeduplicationPrefix:  "test",
		Durable:              "test",
		AckWait:              3,
		MaxAckPending:        1024,
	}

	go func() {
		err = pipeline.PubSubRunner[InputType, OutputType](&cfg, myHandler)
		if err != nil {
			log.Printf("failed to start PubSubRunner, reason: %v", err)
			return
		}
	}()

	logger.Printf("hello")
	time.Sleep(3 * time.Second)

	nc, _ := nats.Connect(ns.ClientURL())
	js, _ := nc.JetStream()
	_, err = js.Publish("pipeline.test.in", []byte("hello"))
	if err != nil {
		fmt.Println(err)
		return
	}

	// Keep the server running
	select {}
}
