package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ardanlabs/conf"
	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/qubic/tick-data-consumer/consume"
	"github.com/qubic/tick-data-consumer/elastic"
	"github.com/qubic/tick-data-consumer/kafka"
	"github.com/qubic/tick-data-consumer/metrics"
	"github.com/qubic/tick-data-consumer/redis"
	"github.com/qubic/tick-data-consumer/status"
	goredis "github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

const envPrefix = "QUBIC_TICK_DATA_CONSUMER"

func main() {
	if err := run(); err != nil {
		log.Fatalf("main: exited with error: %s", err.Error())
	}
}

func run() error {
	log.SetOutput(os.Stdout) // default is stderr

	var cfg struct {
		Elastic struct {
			Addresses   []string `conf:"default:https://localhost:9200"`
			Username    string   `conf:"default:qubic-ingestion"`
			Password    string   `conf:"optional,mask"`
			IndexName   string   `conf:"default:qubic-tick-data-alias"`
			Certificate string   `conf:"default:http_ca.crt"`
			MaxRetries  int      `conf:"default:15"`
			Stub        bool     `conf:"optional"` // only for testing
		}
		Broker struct {
			BootstrapServers []string `conf:"default:localhost:9092"`
			ConsumeTopic     string   `conf:"default:qubic-tick-data"`
			ConsumerGroup    string   `conf:"default:qubic-elastic"`
		}
		Redis struct {
			Enabled           bool          `conf:"default:false"` // publish the highest ingested tick for the status service
			MasterName        string        `conf:"default:elastic-redis"`
			SentinelAddresses []string      `conf:"default:localhost:26379"`
			SentinelPassword  string        `conf:"optional,mask"`
			Password          string        `conf:"optional,mask"`
			DB                int           `conf:"default:0"`
			KeyName           string        `conf:"default:tick-data:highest"`
			Timeout           time.Duration `conf:"default:2s"` // upper limit for blocking the ingestion
		}
		Sync struct {
			MetricsPort      int    `conf:"default:9999"`
			MetricsNamespace string `conf:"default:qubic_kafka"`
			Enabled          bool   `conf:"default:true"` // only for testing
		}
	}

	// load config
	if err := conf.Parse(os.Args[1:], envPrefix, &cfg); err != nil {
		switch {
		case errors.Is(err, conf.ErrHelpWanted):
			usage, err := conf.Usage(envPrefix, &cfg)
			if err != nil {
				return fmt.Errorf("generating config usage: %w", err)
			}
			fmt.Println(usage)
			return nil
		case errors.Is(err, conf.ErrVersionWanted):
			version, err := conf.VersionString(envPrefix, &cfg)
			if err != nil {
				return fmt.Errorf("generating config version: %w", err)
			}
			fmt.Println(version)
			return nil
		}
		return fmt.Errorf("parsing config: %w", err)
	}

	out, err := conf.String(&cfg)
	if err != nil {
		return fmt.Errorf("generating config for output: %w", err)
	}
	log.Printf("main: Config :\n%v\n", out)

	m := kprom.NewMetrics(cfg.Sync.MetricsNamespace,
		kprom.Registerer(prometheus.DefaultRegisterer),
		kprom.Gatherer(prometheus.DefaultGatherer))
	kcl, err := kgo.NewClient(
		kgo.WithHooks(m),
		kgo.SeedBrokers(cfg.Broker.BootstrapServers...),
		kgo.ConsumeTopics(cfg.Broker.ConsumeTopic),
		kgo.ConsumerGroup(cfg.Broker.ConsumerGroup),
		kgo.BlockRebalanceOnPoll(),
		kgo.DisableAutoCommit(),
		// franz-go v1.22 changed the default to RewindOffset(time.Minute); keep re-reading from the start on broker data loss.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.WithLogger(kgo.BasicLogger(os.Stdout, kgo.LogLevelInfo, nil)),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer kcl.Close()

	cert, err := os.ReadFile(cfg.Elastic.Certificate)
	if err != nil {
		log.Printf("[WARN] main: could not read elastic certificate: %v", err)
	}

	var elasticClient consume.ElasticClient
	if cfg.Elastic.Stub {
		log.Printf("[WARN] main: stubbing elastic client")
		elasticClient = &ElasticStubClient{}
	} else {
		esClient, err := elasticsearch.NewClient(elasticsearch.Config{
			Addresses:     cfg.Elastic.Addresses,
			Username:      cfg.Elastic.Username,
			Password:      cfg.Elastic.Password,
			CACert:        cert,
			RetryOnStatus: []int{502, 503, 504, 429},
			MaxRetries:    cfg.Elastic.MaxRetries,
			RetryBackoff:  calculateBackoff(),
			Logger: elastic.NewLogger(&elastictransport.TextLogger{
				Output:             os.Stdout,
				EnableRequestBody:  false,
				EnableResponseBody: true, // Make response body available in the logger so we can log response
			}),
		})
		if err != nil {
			return fmt.Errorf("creating elastic client: %w", err)
		}
		elasticClient = elastic.NewClient(esClient, cfg.Elastic.IndexName)
	}
	consumeMetrics := metrics.NewMetrics(cfg.Sync.MetricsNamespace)
	consumer := kafka.NewClient(kcl, consumeMetrics)

	var tickStore consume.TickStore
	if cfg.Redis.Enabled {
		redisClient := goredis.NewFailoverClient(&goredis.FailoverOptions{
			MasterName:       cfg.Redis.MasterName,
			SentinelAddrs:    cfg.Redis.SentinelAddresses,
			SentinelPassword: cfg.Redis.SentinelPassword,
			Password:         cfg.Redis.Password,
			DB:               cfg.Redis.DB,
		})
		defer redisClient.Close()
		tickStore = redis.NewTickStore(redisClient, cfg.Redis.KeyName, cfg.Redis.Timeout)
	} else {
		log.Println("main: Publishing highest tick to redis is disabled")
	}
	processor := consume.NewTickProcessor(consumer, elasticClient, tickStore, consumeMetrics)

	procError := make(chan error, 1)
	if cfg.Sync.Enabled {
		go func() {
			procError <- processor.Consume()
		}()
	} else {
		log.Println("[WARN] main: Message consuming disabled")
	}

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	// status and metrics endpoint
	serverError := make(chan error, 1)
	go func() {
		log.Printf("main: Starting health and metrics endpoint on port [%d].", cfg.Sync.MetricsPort)
		http.HandleFunc("/health", status.Health)
		http.Handle("/metrics", promhttp.Handler())
		serverError <- http.ListenAndServe(fmt.Sprintf(":%d", cfg.Sync.MetricsPort), nil)
	}()

	log.Println("main: Service started.")

	for {
		select {
		case <-shutdown:
			log.Println("main: Received shutdown signal, shutting down...")
			return nil
		case err := <-procError:
			return fmt.Errorf("[ERROR] processing error: %v", err)
		case err := <-serverError:
			return fmt.Errorf("[ERROR] starting server: %v", err)
		}
	}
}

// calculateBackoff needs retry number because of multi threading
func calculateBackoff() func(i int) time.Duration {
	return func(i int) time.Duration {
		var d time.Duration
		if i < 10 {
			d = time.Second*time.Duration(i) + randomMillis()
		} else {
			d = time.Second*30 + randomMillis()
		}
		log.Printf("[WARN] elasticsearch client retry [%d] in %v.", i, d)
		return d
	}
}

func randomMillis() time.Duration {
	return time.Duration(rand.Intn(1000)) * time.Millisecond
}

type ElasticStubClient struct{}

func (e ElasticStubClient) BulkIndex(_ context.Context, data []*elastic.EsDocument) error {
	log.Printf("[WARN] main: elastic client stubbed! Skipping [%d] documents.", len(data))
	return nil
}
