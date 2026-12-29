package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ardanlabs/conf"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/jellydator/ttlcache/v3"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/qubic/go-data-publisher/status-service/archive"
	"github.com/qubic/go-data-publisher/status-service/archiverv1"
	"github.com/qubic/go-data-publisher/status-service/archiverv2"
	"github.com/qubic/go-data-publisher/status-service/db"
	"github.com/qubic/go-data-publisher/status-service/domain"
	"github.com/qubic/go-data-publisher/status-service/elastic"
	"github.com/qubic/go-data-publisher/status-service/metrics"
	"github.com/qubic/go-data-publisher/status-service/protobuf"
	"github.com/qubic/go-data-publisher/status-service/redis"
	"github.com/qubic/go-data-publisher/status-service/rpc"
	"github.com/qubic/go-data-publisher/status-service/sync"
)

const envPrefix = "QUBIC_STATUS_SERVICE"

const (
	statusSourceArchiver = "archiver"
	statusSourceRedis    = "redis"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("main: exited with error: %s", err.Error())
	}
}

func run() error {
	log.SetOutput(os.Stdout) // default is stderr

	var cfg struct {
		Archiver struct { // only needed with status source `archiver` or if the archiver check is enabled
			Host   string `conf:"default:localhost:8010"`
			Legacy bool   `conf:"default:false"`
		}
		Server struct {
			HttpHost        string `conf:"default:0.0.0.0:8000"`
			GrpcHost        string `conf:"default:0.0.0.0:8001"`
			MetricsHttpHost string `conf:"default:0.0.0.0:9999"`
		}
		Elastic struct {
			Addresses          []string      `conf:"default:https://localhost:9200"`
			Username           string        `conf:"default:qubic-query"`
			Password           string        `conf:"optional,mask"`
			TransactionIndex   string        `conf:"default:qubic-transactions-alias"`
			TickDataIndex      string        `conf:"default:qubic-tick-data-alias"`
			TickIntervalsIndex string        `conf:"default:qubic-tick-intervals-alias"`
			ComputorsIndex     string        `conf:"default:qubic-computors-alias"`
			CertificatePath    string        `conf:"default:http_ca.crt"`
			Delay              time.Duration `conf:"default:800ms"`
		}
		Redis struct { // only needed with status source `redis`
			MasterName        string   `conf:"default:elastic-redis"`
			SentinelAddresses []string `conf:"default:localhost:26379"`
			SentinelPassword  string   `conf:"optional,mask"`
			Password          string   `conf:"optional,mask"`
			DB                int      `conf:"default:0"`
			KeyName           string   `conf:"default:tick-data:highest"`
		}
		EventsElastic struct {
			Addresses       []string      `conf:"default:https://localhost:9200"`
			Username        string        `conf:"default:qubic-query"`
			Password        string        `conf:"optional,mask"`
			EventsIndex     string        `conf:"default:qubic-event-logs-read"`
			CertificatePath string        `conf:"default:http_ca.crt"`
			Delay           time.Duration `conf:"default:800ms"`
		}
		EventsRedis struct {
			MasterName        string   `conf:"default:elastic-redis"`
			SentinelAddresses []string `conf:"default:localhost:26379"`
			SentinelPassword  string   `conf:"optional,mask"`
			Password          string   `conf:"optional,mask"`
			DB                int      `conf:"default:0"`
			KeyName           string   `conf:"default:tick:highest"`
		}
		Sync struct {
			MetricsNamespace       string        `conf:"default:qubic_status_service"`
			InternalStoreFolder    string        `conf:"default:store"`
			NumMaxWorkers          int           `conf:"optional"`
			SkipTicks              bool          `conf:"default:false"`
			StartTick              uint32        `conf:"optional"`
			Transactions           bool          `conf:"default:true"`
			TickData               bool          `conf:"default:true"`
			VerifyFullTickData     bool          `conf:"default:false"`
			IntervalsCacheDuration time.Duration `conf:"default:1m"`
			EventLogs              bool          `conf:"default:true"`
			StatusSource           string        `conf:"default:archiver"` // archiver or redis
			ArchiverCheck          bool          `conf:"default:false"`    // compare archiver to elastic without affecting the status (only for source redis)
			EmptyTickDistance      uint32        `conf:"default:16"`       // must be >= number of workers of the tick data publishers
			EmptyTickDelay         time.Duration `conf:"default:5s"`       // must be > refresh interval of the elastic indices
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

	store, err := db.NewPebbleStore(cfg.Sync.InternalStoreFolder)
	if err != nil {
		return fmt.Errorf("creating db: %w", err)
	}
	defer func(store *db.PebbleStore) {
		err := store.Close()
		if err != nil {
			log.Printf("[ERROR] closing db: %v", err)
		}
	}(store)

	// initialize last processed tick, if necessary
	startTick, err := initializeLastProcessedTick(cfg.Sync.StartTick, store)
	if err != nil {
		return fmt.Errorf("initializing last processed tick: %w", err)
	}
	log.Printf("Resuming from tick: [%d].", startTick)

	logsStartTick, err := initializeLogsLastProcessedTick(store)
	if err != nil {
		return fmt.Errorf("initializing event logs last processed tick: %w", err)
	}
	log.Printf("Resuming event logs from tick: [%d].", logsStartTick)

	cert, err := os.ReadFile(cfg.Elastic.CertificatePath)
	if err != nil {
		log.Printf("[WARN] main: could not read elastic certificate: %v", err)
	}
	esClient, err := elasticsearch.NewClient(elasticsearch.Config{
		Addresses:     cfg.Elastic.Addresses,
		Username:      cfg.Elastic.Username,
		Password:      cfg.Elastic.Password,
		CACert:        cert,
		RetryOnStatus: []int{502, 503, 504, 429},
	})
	if err != nil {
		return fmt.Errorf("creating elastic client: %w", err)
	}
	elasticClient := elastic.NewClient(esClient, cfg.Elastic.TransactionIndex, cfg.Elastic.TickDataIndex, cfg.Elastic.TickIntervalsIndex)

	m := metrics.NewMetrics(cfg.Sync.MetricsNamespace)
	processorConfig := sync.Config{
		SyncTransactions:   cfg.Sync.Transactions,
		SyncTickData:       cfg.Sync.TickData,
		SkipTicks:          cfg.Sync.SkipTicks,
		NumMaxWorkers:      cfg.Sync.NumMaxWorkers,
		ElasticQueryDelay:  cfg.Elastic.Delay,
		VerifyFullTickData: cfg.Sync.VerifyFullTickData,
	}

	syncEnabled := cfg.Sync.Transactions || cfg.Sync.TickData
	if !syncEnabled {
		log.Println("[WARN] main: sync disabled")
	}

	switch cfg.Sync.StatusSource {
	case statusSourceArchiver:
		cl, err := createArchiverClient(cfg.Archiver.Host, cfg.Archiver.Legacy)
		if err != nil {
			return fmt.Errorf("creating archiver client: %w", err)
		}
		processor := sync.NewTickProcessor(cl, elasticClient, store, m, processorConfig)
		if syncEnabled {
			go processor.Synchronize()
			log.Println("main: starting to process")
		}

	case statusSourceRedis:
		ticksClient := redis.NewTicksClient(redis.TicksClientCfg{
			MasterName:        cfg.Redis.MasterName,
			SentinelAddresses: cfg.Redis.SentinelAddresses,
			SentinelPassword:  cfg.Redis.SentinelPassword,
			Password:          cfg.Redis.Password,
			Db:                cfg.Redis.DB,
			HighestTickKey:    cfg.Redis.KeyName,
		})
		defer ticksClient.Close()

		if cfg.Sync.ArchiverCheck && syncEnabled {
			cl, err := createArchiverClient(cfg.Archiver.Host, cfg.Archiver.Legacy)
			if err != nil {
				return fmt.Errorf("creating archiver client: %w", err)
			}
			checkStore, err := db.NewArchiverCheckStore(store)
			if err != nil {
				return fmt.Errorf("creating archiver check store: %w", err)
			}
			checkConfig := processorConfig
			checkConfig.Name = "archiver-check"
			checkConfig.StartAtLatest = true
			checkMetrics := metrics.NewArchiverCheckMetrics(cfg.Sync.MetricsNamespace)
			go sync.NewTickProcessor(cl, elasticClient, checkStore, checkMetrics, checkConfig).Synchronize()
			log.Println("main: starting archiver check")
		}

		lastStatus, err := store.GetSourceStatus()
		if err != nil {
			log.Printf("main: no stored status: %v", err)
			lastStatus = nil
		}
		source := archive.NewSource(ticksClient, elasticClient.WithComputors(cfg.Elastic.ComputorsIndex), lastStatus, archive.Config{
			EmptyTickDistance: cfg.Sync.EmptyTickDistance,
			EmptyTickDelay:    cfg.Sync.EmptyTickDelay,
		})
		// the tick data comes from elastic. So there is only something to verify for the transactions.
		processorConfig.SyncTransactions = true
		processorConfig.SyncTickData = false
		processorConfig.StartAtLatest = true
		if syncEnabled {
			go sync.NewTickProcessor(source, elasticClient, store, m, processorConfig).Synchronize()
			log.Println("main: starting to process without archiver")
		}

	default:
		return fmt.Errorf("unknown status source [%s]", cfg.Sync.StatusSource)
	}

	if cfg.Sync.EventLogs {
		eventLogsCert, err := os.ReadFile(cfg.EventsElastic.CertificatePath)
		if err != nil {
			log.Printf("[WARN] main: could not read event logs elastic certificate: %v", err)
		}
		eventLogsEsClient, err := elasticsearch.NewClient(elasticsearch.Config{
			Addresses:     cfg.EventsElastic.Addresses,
			Username:      cfg.EventsElastic.Username,
			Password:      cfg.EventsElastic.Password,
			CACert:        eventLogsCert,
			RetryOnStatus: []int{502, 503, 504, 429},
		})
		if err != nil {
			return fmt.Errorf("creating event logs elastic client: %w", err)
		}
		eventLogsElasticClient := elastic.NewLogsClient(eventLogsEsClient, cfg.EventsElastic.EventsIndex)
		eventLogsRedisClient := redis.NewLogsClient(redis.LogsRedisClientCfg{
			MasterName:           cfg.EventsRedis.MasterName,
			SentinelAddresses:    cfg.EventsRedis.SentinelAddresses,
			SentinelPassword:     cfg.EventsRedis.SentinelPassword,
			Password:             cfg.EventsRedis.Password,
			Db:                   cfg.EventsRedis.DB,
			LogLastTickStatusKey: cfg.EventsRedis.KeyName,
		})
		defer eventLogsRedisClient.Close()

		eventLogsProcessor := sync.NewLogProcessor(eventLogsElasticClient, eventLogsRedisClient, store, cfg.EventsElastic.Delay, m)

		go eventLogsProcessor.Synchronize()
		log.Println("main: starting to process event logs")
	} else {
		log.Println("[WARN] main: event logs sync disabled")
	}

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	var archiverStatusCache = ttlcache.New[string, *protobuf.GetArchiverStatusResponse](
		ttlcache.WithTTL[string, *protobuf.GetArchiverStatusResponse](time.Second),
		ttlcache.WithDisableTouchOnHit[string, *protobuf.GetArchiverStatusResponse](), // don't refresh ttl upon getting the item from cache
	)
	go archiverStatusCache.Start()
	defer archiverStatusCache.Stop()

	var tickIntervalsCache = ttlcache.New[string, []*domain.TickInterval](
		ttlcache.WithTTL[string, []*domain.TickInterval](cfg.Sync.IntervalsCacheDuration),
		ttlcache.WithDisableTouchOnHit[string, []*domain.TickInterval](), // don't refresh ttl upon getting the item from cache
	)
	go tickIntervalsCache.Start()
	defer tickIntervalsCache.Stop()

	statusCache := rpc.NewStatusService(store, elasticClient, archiverStatusCache, tickIntervalsCache)
	server := rpc.NewStatusServiceServer(cfg.Server.GrpcHost, cfg.Server.HttpHost, statusCache)
	serverError := make(chan error, 1)
	err = server.Start(serverError)
	if err != nil {
		return fmt.Errorf("starting server: %w", err)
	}
	log.Println("main: started web server")

	// metrics endpoint
	metricsServerError := make(chan error, 1)
	go func() {
		log.Printf("main: Starting metrics server on addr [%s].", cfg.Server.MetricsHttpHost)
		http.Handle("/metrics", promhttp.Handler())
		metricsServerError <- http.ListenAndServe(cfg.Server.MetricsHttpHost, nil)
	}()

	log.Println("main: Service started.")

	for {
		select {
		case <-shutdown:
			log.Println("main: Received shutdown signal, shutting down...")
			return nil
		case err := <-metricsServerError:
			return fmt.Errorf("[ERROR] starting metrics endpoint.: %w", err)
		case err := <-serverError:
			return fmt.Errorf("[ERROR] starting server endpoint(s).: %w", err)
		}
	}
}

func createArchiverClient(host string, legacy bool) (sync.ArchiveClient, error) {
	if legacy {
		log.Printf("[WARN] legacy archiver client")
		return archiverv1.NewClient(host)
	}
	return archiverv2.NewClient(host)
}

func initializeLastProcessedTick(startTick uint32, store *db.PebbleStore) (uint32, error) {
	lastProcessedTick, err := store.GetLastProcessedTick()
	if startTick > 0 || errors.Is(err, db.ErrNotFound) {
		return startTick, store.SetLastProcessedTick(startTick)
	} else if err != nil {
		return 0, fmt.Errorf("getting last processed tick: %w", err)
	}
	return lastProcessedTick, nil
}

func initializeLogsLastProcessedTick(store *db.PebbleStore) (uint32, error) {
	lastProcessedTick, err := store.GetLogLastProcessedTick()
	if err != nil {
		if !errors.Is(err, db.ErrNotFound) {
			return 0, fmt.Errorf("failed to read logs last processed tick: %w", err)
		}
		err := store.SetLogLastProcessedTick(0)
		if err != nil {
			return 0, fmt.Errorf("setting initial logs last processed tick: %w", err)
		}
	}
	return lastProcessedTick, nil
}
