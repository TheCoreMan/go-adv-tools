package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"gopkg.in/freeeve/pgn.v1"
)

type GameServer struct {
	pgnScanner *pgn.PGNScanner
	// Issue: this server opens a PGN file but does not keep the file handle, so it cannot close it later.
}

type ChessGameHTTPResponse struct {
	// Issue: fields used with encoding/json need json tags to satisfy musttag and define a stable API shape.
	Meta map[string]string
	Tags map[string]string
}

const (
	// Issue: Go constants should use CamelCase, not ALL_CAPS names.
	DEFAULT_SERVER_ADDR = ":8080"
)

type Moves []pgn.Move

func (m Moves) String() string {
	returnedMoves := ""
	msg := ""
	for _, move := range m {
		// Issue: msg is overwritten on each iteration, so only the last move is returned.
		if move.Promote == pgn.NoPiece {
			msg = fmt.Sprintf("%v%v", move.From, move.To)
		} else {
			msg = fmt.Sprintf("%v%v%v", move.From, move.To, move.Promote)
		}
	}
	returnedMoves = fmt.Sprintf("%v%v", returnedMoves, msg)
	return returnedMoves
}

func (g *GameServer) gameChessHandler(w http.ResponseWriter, r *http.Request) {
	// Issue: r is unused; handlers should either use r.Context() or name the parameter _.
	// while there's more to read in the file
	g.pgnScanner.Next()
	// scan the next game
	game, err := g.pgnScanner.Scan()
	if err != nil {
		moves := Moves{}
		// **** BUG: This is causing a panic - not sure why
		// Issue: game can be nil when Scan returns an error, so game.Moves can panic.
		if game.Moves != nil {
			moves = Moves(game.Moves)
		}
		// Issue: package-level slog calls use the default logger; pass an explicit logger instead.
		slog.Error("Error scanning game", "error", err, "Moves", moves.String(), "Tags", game.Tags)
		http.Error(w, "Error scanning game", http.StatusInternalServerError)
		// Issue: after writing an error response the handler should return immediately.
	}

	if game == nil {
		http.Error(w, "No more games", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	response := ChessGameHTTPResponse{
		// Meta: map[string]string{
		// 	"timestamp": time.Now().String(),
		// },
		// TODO: This doesn't work? Tags: game.Tags,
		// Issue: this response intentionally drops every tag except Result.
		Tags: map[string]string{
			"Result": game.Tags["Result"],
		},
	}
	err = json.NewEncoder(w).Encode(response)
	if err != nil {
		slog.Error("Error encoding response", "error", err)
		http.Error(w, "Error encoding response", http.StatusInternalServerError)
		// Issue: after an encoding failure, return before logging success.
	}
	slog.Debug("Server: Read a game!", "response", response)
}

func newGameServer(fileName string) *GameServer {
	f, err := os.Open(fileName)
	if err != nil {
		slog.Error("Error opening PGN file", "error", err, "file", fileName)
		// Issue: calling os.Exit inside helpers prevents callers from deferring cleanup.
		os.Exit(1)
	}
	// Issue: f is never closed because the server stores only the scanner.
	ps := pgn.NewPGNScanner(f)

	return &GameServer{
		pgnScanner: ps,
	}
}

type resultCounters struct {
	whiteWins int
	blackWins int
	draws     int
}

func main() {
	// Issue: the real work is all in main, making the function too long and making cleanup difficult.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})))
	// Issue: setting and using the default slog logger is rejected by sloglint in this repo.
	mainContext := context.Background()

	pgnFilename := flag.String("file", "lichess_db_standard_rated_2014-07.pgn", "lichess pgn file name")
	flag.Parse()

	if _, err := os.Stat(*pgnFilename); os.IsNotExist(err) {
		slog.Error("File does not exist", "error", err)
		// Issue: os.Exit bypasses any deferred cleanup.
		os.Exit(1)
	}

	serverAddr := os.Getenv("STEP_RUNNER_SERVER_ADDR")
	if serverAddr == "" {
		serverAddr = DEFAULT_SERVER_ADDR
	}

	gameChessServer := newGameServer(*pgnFilename)

	slog.Debug("Starting server...", "ServerAddr", serverAddr)
	// Issue: registering on the default mux can make tests and repeated setup interfere with each other.
	http.HandleFunc("/api/game/chess", gameChessServer.gameChessHandler)
	go func() {
		slog.Debug("Setting up DB (not really)...")
		// Issue: time.Sleep(1) sleeps for one nanosecond, not one second.
		time.Sleep(1)
		// Issue: http.ListenAndServe has no read/write timeouts; use http.Server with timeouts.
		if err := http.ListenAndServe(serverAddr, nil); err != nil {
			slog.Error("Server done", "error", err)
		}
	}()

	// Sleep for a bit to allow the server to start
	// Issue: this magic-number sleep should be named, and a health check would be more reliable.
	time.Sleep(3 * time.Second)
	// We should probably have a health check here...

	slog.Debug("Making HTTP client request...")
	// Issue: this ignores STEP_RUNNER_SERVER_ADDR and sends a request without a context.
	httpResponse, err := http.Get("http://localhost:8080/api/game/chess")
	if err != nil {
		slog.Error("Error creating request", "error", err)
		os.Exit(1)
	}
	slog.Info("HTTP request successful", "Status", httpResponse.Status)
	if httpResponse.StatusCode != http.StatusOK {
		slog.Error("HTTP request failed", "Status", httpResponse.Status)
		// Issue: the response body is not closed before exiting on a non-OK status.
		os.Exit(1)
	}

	content, err := io.ReadAll(httpResponse.Body)
	if err != nil {
		slog.Error("Error reading request body", "error", err)
		os.Exit(1)
	}
	var parsedHTTPResponse ChessGameHTTPResponse
	err = json.Unmarshal(content, &parsedHTTPResponse)
	if err != nil {
		slog.Error("Error unmarshalling JSON", "error", err)
		// Issue: the response body is still open on this exit path.
		os.Exit(1)
	}
	slog.Debug("Unmarshalled JSON from HTTP", "message-size", len(content), "Response", parsedHTTPResponse)

	// There's a local Kafka server running in localhost:9092
	// Create the "chess-game" topic in Kafka
	chessGameTopic := "chess-game"
	slog.Debug("Deleting and creating Kafka topics...", "Topic", chessGameTopic)
	adminClient, err := kafka.NewAdminClient(&kafka.ConfigMap{
		// Issue: repeated string keys and values should be constants.
		"bootstrap.servers": "localhost:9092",
	})
	if err != nil {
		slog.Error("Error creating Kafka admin client", "error", err)
		os.Exit(1)
	}

	topicSpec := kafka.TopicSpecification{
		Topic:             chessGameTopic,
		NumPartitions:     1,
		ReplicationFactor: 1,
		// Also, we need to increase the max message size to 10MB
		// This is because the default max message size is 1MB
		// This is done by setting the "max.message.bytes" configuration
		Config: map[string]string{
			"max.message.bytes": "10000000",
		},
	}
	_, err = adminClient.DeleteTopics(mainContext, []string{chessGameTopic})
	if err != nil {
		slog.Warn("Error deleting Kafka topic", "error", err)
	}
	_, err = adminClient.CreateTopics(mainContext, []kafka.TopicSpecification{topicSpec})
	if err != nil {
		slog.Error("Error creating Kafka topic", "error", err)
		// Issue: adminClient is not closed before this exit.
		os.Exit(1)
	}

	// Create a new Kafka producer and product the req.Body to the Kafka topic
	// named "chess-game"
	slog.Debug("Creating Kafka producer...")
	kafkaProducer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
	})
	if err != nil {
		slog.Error("Error creating Kafka producer", "error", err)
		os.Exit(1)
	}

	slog.Debug("Producing message to Kafka...")
	valueToProduceToKafka, err := json.Marshal(parsedHTTPResponse)
	if err != nil {
		slog.Error("Error marshalling JSON", "error", err)
		// Issue: adminClient and kafkaProducer are not closed before this exit.
		os.Exit(1)
	}
	deliveryChan := make(chan kafka.Event)
	// Issue: Produce returns an error that must be checked.
	kafkaProducer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &chessGameTopic, Partition: kafka.PartitionAny},
		Value:          valueToProduceToKafka,
	}, deliveryChan)

	// Wait for the Kafka producer to finish
	// Issue: this timeout is a magic number and Flush can leave undelivered messages.
	kafkaProducer.Flush(5 * 1000)

	// Print events from the delivery channel, async
	go func() {
		// Issue: this goroutine can outlive main, and the comment has a typo.
		// interate with index
		i := 0
		for e := range deliveryChan {
			slog.Debug("Kafka delivery event", "Event", e, "idx", i)
			i++
		}
	}()

	// Create a new Kafka consumer and consume the message from the Kafka topic
	slog.Debug("Creating Kafka consumer...")
	kafkaConsumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id":          "chess-game-group",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		slog.Error("Error creating Kafka consumer", "error", err)
		os.Exit(1)
	}

	// Issue: Subscribe returns an error that must be checked.
	kafkaConsumer.Subscribe(chessGameTopic, nil)

	slog.Debug("Consuming message from Kafka...")
	// Issue: this timeout is a magic number.
	consumedMessage, err := kafkaConsumer.ReadMessage(10 * time.Second)
	if err != nil {
		slog.Error("Error reading message from Kafka", "error", err)
		os.Exit(1)
	}

	slog.Debug("Consumed a message", "Message", consumedMessage)

	// Issue: this variable name shadows the resultCounters type name.
	resultCounters := resultCounters{
		whiteWins: 0,
		blackWins: 0,
		draws:     0,
	}

	var chessGameFromKafka ChessGameHTTPResponse
	// Issue: consumedMessage.Value is already []byte, so this conversion is unnecessary.
	err = json.Unmarshal([]byte(consumedMessage.Value), &chessGameFromKafka)
	if err != nil {
		slog.Error("Error unmarshalling JSON", "error", err)
		os.Exit(1)
	}
	slog.Debug("Unmarshalled JSON from Kafka message", "Response", chessGameFromKafka)

	// update based on "Result" tag
	switch chessGameFromKafka.Tags["Result"] {
	case "1-0":
		resultCounters.whiteWins++
	case "0-1":
		resultCounters.blackWins++
	case "1/2-1/2":
		resultCounters.draws++
	default:
		slog.Warn("Unknown result", "Result", chessGameFromKafka.Tags["Result"])
		// Probably need a metric here?
	}

	// Issue: fmt.Printf is forbidden by the repo lint config; use structured logging.
	fmt.Printf("Results summary: %+v\n", resultCounters)

	// Issue: manual closes at the end are skipped by every earlier os.Exit path; defer cleanup after creation.
	// Issue: Close errors from Body and kafkaConsumer are ignored.
	httpResponse.Body.Close()
	adminClient.Close()
	kafkaProducer.Close()
	kafkaConsumer.Close()
}
