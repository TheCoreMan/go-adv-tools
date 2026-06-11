package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"gopkg.in/freeeve/pgn.v1"

	_ "net/http/pprof"
)

type gameServer struct {
	pgnFile    *os.File
	pgnScanner *pgn.PGNScanner
	logger     *slog.Logger
	mu         sync.Mutex
}

type chessGameHTTPResponse struct {
	Meta map[string]string `json:"meta,omitempty"`
	Tags map[string]string `json:"tags"`
}

type resultCounters struct {
	whiteWins int
	blackWins int
	draws     int
}

type moves []pgn.Move

const (
	defaultServerAddr  = ":8080"
	chessGameEndpoint  = "/api/game/chess"
	chessGameTopic     = "chess-game"
	kafkaBootstrapKey  = "bootstrap.servers"
	kafkaBootstrapAddr = "localhost:9092"
	kafkaGroupID       = "chess-game-group"
	maxMessageBytes    = "10000000"
	defaultPGNFileName = "lichess_db_standard_rated_2014-07.pgn"

	serverStartupDelay = 3 * time.Second
	serverReadTimeout  = 5 * time.Second
	// very slow for profiling demo
	serverWriteTimeout  = 100 * time.Second
	serverIdleTimeout   = 30 * time.Second
	httpRequestTimeout  = 10 * time.Second
	kafkaFlushTimeout   = 5 * time.Second
	kafkaConsumeTimeout = 10 * time.Second

	slowSummaryIterations = 200
	slowSummaryFanout     = 50
	slowLockDelay         = 250 * time.Millisecond
	blockProfileDelay     = 250 * time.Millisecond
)

var (
	slowSummarySink   uint64
	blockProfileQueue = make(chan string, 1)
	racyCounter       int
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// PROFILING
	runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)

	go func() {
		logger.Info("Starting pprof server", "addr", "localhost:6060")
		if err := http.ListenAndServe("localhost:6060", nil); err != nil {
			logger.Error("pprof server stopped", "error", err)
		}
	}()

	if err := run(ctx, logger); err != nil {
		logger.Error("Fatal error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	pgnFilename := flag.String("file", defaultPGNFileName, "lichess pgn file name")
	exitImmediate := flag.Bool("exit-immediate", false, "exit after the demo request and Kafka round trip")
	flag.Parse()

	if _, err := os.Stat(*pgnFilename); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("PGN file does not exist: %w", err)
	}

	serverAddr := os.Getenv("STEP_RUNNER_SERVER_ADDR")
	if serverAddr == "" {
		serverAddr = defaultServerAddr
	}

	gameChessServer, err := newGameServer(*pgnFilename, logger)
	if err != nil {
		return err
	}
	defer gameChessServer.close()

	httpServer := startHTTPServer(serverAddr, gameChessServer, logger)
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), serverWriteTimeout)
		defer cancel()
		shutdownHTTPServer(shutdownCtx, httpServer, logger)
	}()

	// This exercise uses a fixed delay instead of a health check to keep the example compact.
	time.Sleep(serverStartupDelay)

	parsedHTTPResponse, err := requestChessGame(ctx, serverAddr, logger)
	if err != nil {
		return err
	}

	err = recreateKafkaTopic(ctx, chessGameTopic, logger)
	if err != nil {
		return err
	}

	valueToProduceToKafka, err := json.Marshal(parsedHTTPResponse)
	if err != nil {
		return fmt.Errorf("marshal HTTP response for Kafka: %w", err)
	}

	err = produceKafkaMessage(chessGameTopic, valueToProduceToKafka, logger)
	if err != nil {
		return err
	}

	consumedMessage, err := consumeKafkaMessage(chessGameTopic, logger)
	if err != nil {
		return err
	}

	counters, err := countKafkaResult(consumedMessage.Value, logger)
	if err != nil {
		return err
	}

	logger.InfoContext(
		ctx,
		"Results summary",
		"whiteWins",
		counters.whiteWins,
		"blackWins",
		counters.blackWins,
		"draws",
		counters.draws,
	)

	if *exitImmediate {
		return nil
	}

	logger.InfoContext(ctx, "Server is running until interrupted", "serverAddr", serverAddr)
	<-ctx.Done()

	return nil
}

func newGameServer(fileName string, logger *slog.Logger) (*gameServer, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, fmt.Errorf("open PGN file %q: %w", fileName, err)
	}

	return &gameServer{
		pgnFile:    file,
		pgnScanner: pgn.NewPGNScanner(file),
		logger:     logger,
	}, nil
}

func (g *gameServer) close() {
	if err := g.pgnFile.Close(); err != nil {
		g.logger.Warn("Error closing PGN file", "error", err)
	}
}

func (g *gameServer) gameChessHandler(w http.ResponseWriter, request *http.Request) {
	ctx := request.Context()

	g.mu.Lock()
	g.pgnScanner.Next()

	game, err := g.pgnScanner.Scan()
	g.mu.Unlock()

	if err != nil {
		var scannedMoves moves
		var tags map[string]string
		if game != nil {
			scannedMoves = moves(game.Moves)
			tags = game.Tags
		}
		g.logger.ErrorContext(ctx, "Error scanning game", "error", err, "moves", scannedMoves.String(), "tags", tags)
		http.Error(w, "Error scanning game", http.StatusInternalServerError)
		return
	}

	if game == nil {
		http.Error(w, "No more games", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	response := chessGameHTTPResponse{
		Tags: map[string]string{
			"Result": game.Tags["Result"],
		},
	}
	query := request.URL.Query()
	if query.Get("slow") == "1" {
		response.Meta = map[string]string{
			"slowSummary": g.intentionallySlowSummary(ctx, game),
		}
	}
	if query.Get("slow-lock") == "1" {
		response.Meta = map[string]string{
			"slowLockSummary": g.intentionallySlowLockedSummary(ctx, game),
		}
	}
	if query.Get("block") == "1" {
		response.Meta = map[string]string{
			"blockResult": intentionallyBlockingQueue(ctx, game.Tags["Result"]),
		}
	}
	if query.Get("race") == "1" {
		response.Meta = map[string]string{
			"raceCounter": intentionallyRacyCounter(ctx),
		}
	}

	err = json.NewEncoder(w).Encode(response)
	if err != nil {
		g.logger.ErrorContext(ctx, "Error encoding response", "error", err)
		http.Error(w, "Error encoding response", http.StatusInternalServerError)
		return
	}
	g.logger.DebugContext(ctx, "Server read a game", "response", response)
}

func (g *gameServer) intentionallySlowLockedSummary(ctx context.Context, game *pgn.Game) string {
	g.mu.Lock()
	defer g.mu.Unlock()

	select {
	case <-ctx.Done():
		return fmt.Sprintf("slow locked summary canceled: %v", ctx.Err())
	case <-time.After(slowLockDelay):
	}

	return g.intentionallySlowSummary(ctx, game)
}

func intentionallyBlockingQueue(ctx context.Context, result string) string {
	select {
	case <-ctx.Done():
		return fmt.Sprintf("blocking queue canceled: %v", ctx.Err())
	case blockProfileQueue <- result:
	}

	select {
	case <-ctx.Done():
		return fmt.Sprintf("blocking queue canceled: %v", ctx.Err())
	case <-time.After(blockProfileDelay):
	}

	select {
	case <-ctx.Done():
		return fmt.Sprintf("blocking queue canceled: %v", ctx.Err())
	case queuedResult := <-blockProfileQueue:
		return queuedResult
	}
}

func intentionallyRacyCounter(ctx context.Context) string {
	racyCounter = 0

	var wg sync.WaitGroup
	for worker := 0; worker < 2; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iteration := 0; iteration < 1000; iteration++ {
				if ctx.Err() != nil {
					return
				}
				racyCounter++
			}
		}()
	}
	wg.Wait()

	return fmt.Sprintf("%d", racyCounter)
}

func (g *gameServer) intentionallySlowSummary(ctx context.Context, game *pgn.Game) string {
	fragments := make([]string, 0, len(game.Tags)+len(game.Moves))
	for key, value := range game.Tags {
		fragments = append(fragments, fmt.Sprintf("%s=%s", key, value))
	}
	for _, move := range game.Moves {
		fragments = append(fragments, fmt.Sprintf("%v%v%v", move.From, move.To, move.Promote))
	}
	if len(fragments) == 0 {
		fragments = append(fragments, "empty-game")
	}

	var result string
	var checksum uint64

	for iteration := 0; iteration < slowSummaryIterations; iteration++ {
		if err := ctx.Err(); err != nil {
			return fmt.Sprintf("slow summary canceled: %v checksum=%d", err, checksum)
		}

		if iteration%10 == 0 {
			g.logger.DebugContext(ctx, "Slow summary iteration", "iteration", iteration)
		}
		var summary string
		for fanout := 0; fanout < slowSummaryFanout; fanout++ {
			if err := ctx.Err(); err != nil {
				return fmt.Sprintf("slow summary canceled: %v checksum=%d", err, checksum)
			}

			for _, fragment := range fragments {
				summary += fmt.Sprintf("%06d:%03d:%s|", iteration, fanout, fragment)
			}
		}
		result = strings.ToUpper(summary)

		digest := sha256.Sum256([]byte(result))
		checksum += binary.LittleEndian.Uint64(digest[:8])
	}

	slowSummarySink = checksum

	return fmt.Sprintf("%s checksum=%d", result, checksum)
}

func (m moves) String() string {
	var builder strings.Builder
	for _, move := range m {
		if move.Promote == pgn.NoPiece {
			_, _ = fmt.Fprintf(&builder, "%v%v", move.From, move.To)
			continue
		}
		_, _ = fmt.Fprintf(&builder, "%v%v%v", move.From, move.To, move.Promote)
	}

	return builder.String()
}

func startHTTPServer(serverAddr string, gameChessServer *gameServer, logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc(chessGameEndpoint, gameChessServer.gameChessHandler)

	server := &http.Server{
		Addr:         serverAddr,
		Handler:      mux,
		ReadTimeout:  serverReadTimeout,
		WriteTimeout: serverWriteTimeout,
		IdleTimeout:  serverIdleTimeout,
	}

	go func() {
		logger.Debug("Starting server", "serverAddr", serverAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("Server stopped", "error", err)
		}
	}()

	return server
}

func shutdownHTTPServer(ctx context.Context, server *http.Server, logger *slog.Logger) {
	if err := server.Shutdown(ctx); err != nil {
		logger.WarnContext(ctx, "Error shutting down HTTP server", "error", err)
	}
}

func requestChessGame(ctx context.Context, serverAddr string, logger *slog.Logger) (chessGameHTTPResponse, error) {
	requestCtx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()

	requestURL, err := localHTTPURL(serverAddr, chessGameEndpoint)
	if err != nil {
		return chessGameHTTPResponse{}, err
	}

	//nolint:gosec // The configured address is parsed and forced into a local self-request URL.
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, requestURL, nil)
	if err != nil {
		return chessGameHTTPResponse{}, fmt.Errorf("create HTTP request: %w", err)
	}

	logger.DebugContext(ctx, "Making HTTP client request", "url", requestURL)
	//nolint:gosec // The client intentionally calls the local server started by this process.
	httpResponse, err := http.DefaultClient.Do(request)
	if err != nil {
		return chessGameHTTPResponse{}, fmt.Errorf("send HTTP request: %w", err)
	}
	defer closeResponseBody(httpResponse.Body, logger)

	logger.InfoContext(ctx, "HTTP request successful", "status", httpResponse.Status)
	if httpResponse.StatusCode != http.StatusOK {
		return chessGameHTTPResponse{}, fmt.Errorf("unexpected HTTP status: %s", httpResponse.Status)
	}

	content, err := io.ReadAll(httpResponse.Body)
	if err != nil {
		return chessGameHTTPResponse{}, fmt.Errorf("read HTTP response body: %w", err)
	}

	var parsedHTTPResponse chessGameHTTPResponse
	err = json.Unmarshal(content, &parsedHTTPResponse)
	if err != nil {
		return chessGameHTTPResponse{}, fmt.Errorf("unmarshal HTTP response JSON: %w", err)
	}
	logger.DebugContext(ctx, "Unmarshalled JSON from HTTP", "messageSize", len(content), "response", parsedHTTPResponse)

	return parsedHTTPResponse, nil
}

func closeResponseBody(body io.Closer, logger *slog.Logger) {
	if err := body.Close(); err != nil {
		logger.Warn("Error closing HTTP response body", "error", err)
	}
}

func localHTTPURL(serverAddr string, path string) (string, error) {
	host, port, err := net.SplitHostPort(serverAddr)
	if err != nil {
		return "", fmt.Errorf("parse server address %q: %w", serverAddr, err)
	}
	if host == "" {
		host = "localhost"
	}

	return (&url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, port),
		Path:   path,
	}).String(), nil
}

func recreateKafkaTopic(ctx context.Context, topic string, logger *slog.Logger) error {
	logger.DebugContext(ctx, "Deleting and creating Kafka topics", "topic", topic)
	adminClient, err := kafka.NewAdminClient(&kafka.ConfigMap{
		kafkaBootstrapKey: kafkaBootstrapAddr,
	})
	if err != nil {
		return fmt.Errorf("create Kafka admin client: %w", err)
	}
	defer adminClient.Close()

	topicSpec := kafka.TopicSpecification{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
		Config: map[string]string{
			"max.message.bytes": maxMessageBytes,
		},
	}

	if _, err = adminClient.DeleteTopics(ctx, []string{topic}); err != nil {
		logger.WarnContext(ctx, "Error deleting Kafka topic", "error", err)
	}
	if _, err = adminClient.CreateTopics(ctx, []kafka.TopicSpecification{topicSpec}); err != nil {
		return fmt.Errorf("create Kafka topic: %w", err)
	}

	return nil
}

func produceKafkaMessage(topic string, value []byte, logger *slog.Logger) error {
	logger.Debug("Creating Kafka producer")
	kafkaProducer, err := kafka.NewProducer(&kafka.ConfigMap{
		kafkaBootstrapKey: kafkaBootstrapAddr,
	})
	if err != nil {
		return fmt.Errorf("create Kafka producer: %w", err)
	}
	defer kafkaProducer.Close()

	logger.Debug("Producing message to Kafka")
	deliveryChan := make(chan kafka.Event, 1)
	err = kafkaProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          value,
	}, deliveryChan)
	if err != nil {
		return fmt.Errorf("produce Kafka message: %w", err)
	}

	if remainingMessages := kafkaProducer.Flush(int(kafkaFlushTimeout.Milliseconds())); remainingMessages > 0 {
		return fmt.Errorf("flush Kafka producer: %d messages were not delivered", remainingMessages)
	}

	deliveryEvent := <-deliveryChan
	message, ok := deliveryEvent.(*kafka.Message)
	if !ok {
		logger.Debug("Kafka delivery event", "event", deliveryEvent)
		return nil
	}
	if message.TopicPartition.Error != nil {
		return fmt.Errorf("deliver Kafka message: %w", message.TopicPartition.Error)
	}
	logger.Debug("Kafka message delivered", "topicPartition", message.TopicPartition)

	return nil
}

func consumeKafkaMessage(topic string, logger *slog.Logger) (*kafka.Message, error) {
	logger.Debug("Creating Kafka consumer")
	kafkaConsumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		kafkaBootstrapKey:    kafkaBootstrapAddr,
		"group.id":           kafkaGroupID,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	})
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer closeKafkaConsumer(kafkaConsumer, logger)

	err = kafkaConsumer.Subscribe(topic, nil)
	if err != nil {
		return nil, fmt.Errorf("subscribe to Kafka topic: %w", err)
	}

	logger.Debug("Consuming message from Kafka")
	consumedMessage, err := kafkaConsumer.ReadMessage(kafkaConsumeTimeout)
	if err != nil {
		return nil, fmt.Errorf("read message from Kafka: %w", err)
	}

	logger.Debug("Consumed a message", "message", consumedMessage)

	return consumedMessage, nil
}

func closeKafkaConsumer(kafkaConsumer *kafka.Consumer, logger *slog.Logger) {
	if err := kafkaConsumer.Close(); err != nil {
		logger.Warn("Error closing Kafka consumer", "error", err)
	}
}

func countKafkaResult(value []byte, logger *slog.Logger) (resultCounters, error) {
	var chessGameFromKafka chessGameHTTPResponse
	if err := json.Unmarshal(value, &chessGameFromKafka); err != nil {
		return resultCounters{}, fmt.Errorf("unmarshal Kafka message JSON: %w", err)
	}
	logger.Debug("Unmarshalled JSON from Kafka message", "response", chessGameFromKafka)

	counters := resultCounters{}
	switch chessGameFromKafka.Tags["Result"] {
	case "1-0":
		counters.whiteWins++
	case "0-1":
		counters.blackWins++
	case "1/2-1/2":
		counters.draws++
	default:
		logger.Warn("Unknown result", "result", chessGameFromKafka.Tags["Result"])
	}

	return counters, nil
}
