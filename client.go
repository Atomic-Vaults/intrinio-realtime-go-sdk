package intrinio

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var selfHealBackoffs [5]int = [5]int{10, 30, 60, 300, 600}

var reconnectDelay = 10 * time.Second

// stopGracePeriod is how long Stop waits for the server to close the socket after the close message before closing it
var stopGracePeriod = 5 * time.Second

// attemptTimeout bounds one authorization or one dial, so a server that takes the connection and then stalls cannot
// hold a start or a reconnect
var attemptTimeout = 30 * time.Second

// writeTimeout bounds one websocket write; a write that times out closes the connection, which the client then replaces
var writeTimeout = 10 * time.Second

// ErrStopped is returned by StartContext when Stop is called before the client connects, or when a later StartContext
// replaces one that is still connecting
var ErrStopped = errors.New("intrinio client stopped")

// ErrAlreadyStarted is returned by StartContext while the client is running. Stop it first.
var ErrAlreadyStarted = errors.New("intrinio client already started")

// testHookDialWatcher, when set, runs as a dial's cancellation watcher starts, so tests can delay it
var testHookDialWatcher func()

// message is one websocket message and the generation of the connection it arrived on
type message struct {
	gen  uint64
	data []byte
}

const (
	HEARTBEAT_INTERVAL       int = 20
	MAX_OPTIONS_QUEUE_DEPTH  int = 20000
	MAX_EQUITIES_QUEUE_DEPTH int = 10000
)

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// doBackoff calls fn until it succeeds, sleeping the self-heal backoffs in between, and gives up once stop is closed,
// including before the first attempt. It reports whether fn succeeded.
func doBackoff(fn func() bool, stop <-chan struct{}) bool {
	for i := 0; ; i = min(i+1, len(selfHealBackoffs)-1) {
		if isStopped(stop) {
			return false
		}
		if fn() {
			return true
		}
		if !sleepOrStop(time.Duration(selfHealBackoffs[i])*time.Second, stop) {
			return false
		}
	}
}

// sleepOrStop sleeps for d and reports false instead if stop is closed first
func sleepOrStop(d time.Duration, stop <-chan struct{}) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-stop:
		return false
	}
}

func isStopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// stopContext returns a context that is cancelled once stop is closed, so an authorization or a dial in flight gives up
// with the run
func stopContext(stop <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// A Client runs at most one run at a time: the workers, one reader and one writer, from StartContext until Stop. Each
// connection belongs to the run that dialed it. The reader reads it, hands each replacement to the writer, and closes it
// when a read fails; the writer is the only goroutine that writes to it, and joins every subscription on it before
// anything else, so no connection is shared and a connection a run gave up on is never published.
type Client struct {
	tokenMu         sync.Mutex // guards token and tokenUpdateTime, which every connection attempt reads
	token           string
	tokenUpdateTime time.Time
	dataMsgCount    atomic.Uint64
	txtMsgCount     uint32
	connGen         atomic.Uint64 // the current connection's generation, bumped by read() when a connection drops
	workMu          sync.RWMutex  // read-held while a message is handled, so a drop can wait out its connection's last ones
	workerCount     int
	subscriptionsMu sync.Mutex // guards subscriptions and isClosed, and is held while queueing their joins and leaves
	subscriptions   map[string]bool
	isClosed        bool            // no connection takes messages: joins and leaves only change subscriptions, and the next connection joins them all
	lifecycleMu     sync.Mutex      // guards stop, running and wsConn, and adding to runWg
	stop            chan struct{}   // the connecting start's or the running run's stop signal, closed by Stop or a later start
	running         bool            // a run's goroutines are up; cleared once Stop has waited for them
	wsConn          *websocket.Conn // the running run's newest connection, which Stop closes
	runWg           sync.WaitGroup  // every goroutine of the running run: workers, read and write
	readChannel     chan message
	writeChannel    chan []byte
	httpClient      *http.Client
	config          Config
	work            func(stop <-chan struct{})
	onDisconnect    func()
	composeJoinMsg  func(string) []byte
	composeLeaveMsg func(string) []byte
}

func NewOptionsClient(
	c Config,
	onTrade func(OptionTrade),
	onQuote func(OptionQuote),
	onRefresh func(OptionRefresh),
	onUnusualActivity func(OptionUnusualActivity)) *Client {
	client := &Client{
		isClosed:      true,
		workerCount:   1,
		readChannel:   make(chan message, MAX_OPTIONS_QUEUE_DEPTH),
		writeChannel:  make(chan []byte, 1000),
		subscriptions: make(map[string]bool),
		httpClient:    http.DefaultClient,
		config:        c,
	}
	if onTrade != nil {
		client.workerCount++
	}
	if onQuote != nil {
		client.workerCount += 8
	}
	handle := func(data []byte) { workOnOptions(data, onTrade, onQuote, onRefresh, onUnusualActivity) }
	client.work = func(stop <-chan struct{}) {
		for {
			select {
			case msg := <-client.readChannel:
				client.handle(msg, handle)
			case <-stop:
				return
			}
		}
	}
	client.composeJoinMsg = func(symbol string) []byte {
		return composeOptionJoinMsg(
			onTrade != nil,
			onQuote != nil,
			onRefresh != nil,
			onUnusualActivity != nil,
			symbol)
	}
	client.composeLeaveMsg = composeOptionLeaveMsg
	return client
}

func NewEquitiesClient(
	c Config,
	onTrade func(EquityTrade),
	onQuote func(EquityQuote)) *Client {
	client := &Client{
		isClosed:      true,
		workerCount:   2,
		readChannel:   make(chan message, MAX_EQUITIES_QUEUE_DEPTH),
		writeChannel:  make(chan []byte, 1000),
		subscriptions: make(map[string]bool),
		httpClient:    http.DefaultClient,
		config:        c,
	}
	if onQuote != nil {
		client.workerCount += 2
	}
	handle := func(data []byte) { workOnEquities(data, onTrade, onQuote) }
	client.work = func(stop <-chan struct{}) {
		for {
			select {
			case msg := <-client.readChannel:
				client.handle(msg, handle)
			case <-stop:
				return
			}
		}
	}
	client.composeJoinMsg = func(symbol string) []byte {
		return composeEquityJoinMsg(
			onTrade != nil,
			onQuote != nil,
			symbol)
	}
	client.composeLeaveMsg = composeEquityLeaveMsg
	return client
}

// handle passes msg to fn unless the connection it arrived on has dropped since
func (client *Client) handle(msg message, fn func([]byte)) {
	client.workMu.RLock()
	defer client.workMu.RUnlock()
	if msg.gen == client.connGen.Load() {
		fn(msg.data)
	}
}

func (client *Client) trySetToken(ctx context.Context) bool {
	log.Print("Client - Authorizing...")
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	req, httpNewReqErr := http.NewRequestWithContext(ctx, "GET", client.config.getAuthUrl(), nil)
	if httpNewReqErr != nil {
		log.Printf("Client - Authorization Failure: %v\n", httpNewReqErr)
		return false
	}
	req.Header.Add("Client-Information", "IntrinioRealtimeOptionsGoSDKv3.1")
	resp, httpDoErr := client.httpClient.Do(req)
	if httpDoErr != nil {
		log.Printf("Client - Authorization Failure: %v\n", httpDoErr)
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		log.Printf("Client - Authorization Failure: %v\n", resp.Status)
		return false
	}
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		log.Printf("Client - Authorization Failure: %v\n", readErr)
		return false
	}
	client.tokenMu.Lock()
	client.token = string(body)
	client.tokenUpdateTime = time.Now()
	client.tokenMu.Unlock()
	log.Print("Client - Authorization successful")
	return true
}

// freshToken returns the cached token, authorizing first once it is a day old or was dropped after a failed dial
func (client *Client) freshToken(ctx context.Context) (string, bool) {
	client.tokenMu.Lock()
	token, fresh := client.token, time.Since(client.tokenUpdateTime) < (24*time.Hour)
	client.tokenMu.Unlock()
	if fresh {
		return token, true
	}
	if !client.trySetToken(ctx) {
		return "", false
	}
	client.tokenMu.Lock()
	defer client.tokenMu.Unlock()
	return client.token, true
}

// dropToken makes the next attempt authorize again, since a rejected dial may mean a rejected token
func (client *Client) dropToken() {
	client.tokenMu.Lock()
	client.tokenUpdateTime = time.Time{}
	client.tokenMu.Unlock()
}

// wsHeader selects the message format the parsers expect, on the first connection and every reconnection alike
func wsHeader() map[string][]string {
	return map[string][]string{"UseNewEquitiesFormat": {"v2"}, "Client-Information": {"IntrinioRealtimeOptionsGoSDKv3.1"}}
}

// connectOnce authorizes if needed and dials once. The connection it returns belongs to the caller, which publishes it
// or closes it.
func (client *Client) connectOnce(ctx context.Context) *websocket.Conn {
	token, authorized := client.freshToken(ctx)
	if !authorized {
		return nil
	}
	log.Println("Client - Connecting...")
	// The websocket library applies ctx's deadline to the handshake but not its cancellation, so a watcher closes the
	// socket being dialed once ctx is done. Watch ctx itself: the context the library passes in is cancelled when the
	// dial returns, even on success.
	dialed := make(chan struct{})
	var watcher sync.WaitGroup
	var closedOnCancel atomic.Bool
	dialer := websocket.Dialer{
		ReadBufferSize:   10240,
		WriteBufferSize:  128,
		HandshakeTimeout: attemptTimeout,
		NetDialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			netConn, err := (&net.Dialer{}).DialContext(dialCtx, network, addr)
			if err != nil {
				return nil, err
			}
			watcher.Add(1)
			go func() {
				defer watcher.Done()
				if testHookDialWatcher != nil {
					testHookDialWatcher()
				}
				select {
				case <-ctx.Done():
					closedOnCancel.Store(true)
					_ = netConn.Close()
				case <-dialed:
				}
			}()
			return netConn, nil
		},
	}
	conn, resp, dialErr := dialer.DialContext(ctx, client.config.getWSUrl(token), wsHeader())
	// Retire the watcher before handing the connection on. Left running, it could first run once the caller is done
	// with ctx and cancels it, find both channels ready and close a connection in use.
	close(dialed)
	watcher.Wait()
	if dialErr != nil {
		log.Printf("Client - Connection failure: %v\n", dialErr)
		client.dropToken()
		return nil
	}
	if closedOnCancel.Load() {
		_ = conn.Close()
		log.Println("Client - Connection abandoned")
		return nil
	}
	log.Printf("Client - Status: %s\n", resp.Status)
	return conn
}

// markClosed stops joins and leaves from being queued until the next connection is open
func (client *Client) markClosed() {
	client.subscriptionsMu.Lock()
	client.isClosed = true
	client.subscriptionsMu.Unlock()
}

// open joins every subscription on a new connection, then lets joins and leaves through to it. It runs on the writer
// before the writer sends anything else on conn, so a join or leave queued once it returns follows the joins. What is
// still queued was meant for the dropped connection: its joins are among the subscriptions and its leaves are moot.
// The joins are written directly rather than queued, so any number of subscriptions fits.
func (client *Client) open(conn *websocket.Conn) bool {
	client.subscriptionsMu.Lock()
	for drained := false; !drained; {
		select {
		case <-client.writeChannel:
		default:
			drained = true
		}
	}
	joins := make([][]byte, 0, len(client.subscriptions))
	for key := range client.subscriptions {
		joins = append(joins, client.composeJoinMsg(key))
	}
	client.isClosed = false
	client.subscriptionsMu.Unlock()

	if len(joins) > 0 {
		log.Printf("Client - Joining %d channels", len(joins))
	}
	for _, join := range joins {
		if !client.send(conn, join) {
			return false
		}
	}
	return true
}

// send writes one message on conn. A failed write closes conn, so the reader sees the failure and reconnects.
func (client *Client) send(conn *websocket.Conn, data []byte) bool {
	_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		log.Printf("Client - Write failure: %v\n", err)
		_ = conn.Close()
		return false
	}
	return true
}

// reconnect redials after reconnectDelay until it is connected and returns the new connection, or nil once stopped
func (client *Client) reconnect(stop <-chan struct{}) *websocket.Conn {
	if !sleepOrStop(reconnectDelay, stop) {
		return nil
	}
	ctx, cancel := stopContext(stop)
	defer cancel()
	var conn *websocket.Conn
	doBackoff(func() bool {
		log.Println("Client - Reconnecting...")
		conn = client.connectOnce(ctx)
		return conn != nil
	}, stop)
	if conn == nil {
		return nil
	}
	client.lifecycleMu.Lock()
	defer client.lifecycleMu.Unlock()
	if isStopped(stop) {
		_ = conn.Close() // stopped while dialing, so it is not published for Stop to close
		return nil
	}
	client.wsConn = conn
	return conn
}

// write is the only goroutine that writes to the run's connections. conns delivers each connection to it.
func (client *Client) write(stop <-chan struct{}, conns <-chan *websocket.Conn) {
	defer client.runWg.Done()
	heartbeat := time.NewTicker(time.Duration(HEARTBEAT_INTERVAL) * time.Second)
	defer heartbeat.Stop()
	// nil until a connection is open and again once a write to it fails: what is dequeued meanwhile was meant for that
	// connection, and the next one joins the subscriptions anyway
	var conn *websocket.Conn
	for {
		select {
		case <-stop:
			if conn != nil {
				client.closeConn(conn)
			}
			return
		case next := <-conns:
			conn = nil
			if client.open(next) {
				conn = next
			}
		case <-heartbeat.C:
			if conn != nil && !client.send(conn, []byte{}) {
				conn = nil
			}
			client.LogStats()
		case data := <-client.writeChannel:
			if conn != nil && !client.send(conn, data) {
				conn = nil
			}
		}
	}
}

// closeConn sends what Stop queued (its leaves) and then the close message; the server answers by closing the socket,
// which ends read()
func (client *Client) closeConn(conn *websocket.Conn) {
	for drained := false; !drained; {
		select {
		case data := <-client.writeChannel:
			if !client.send(conn, data) {
				return
			}
		default:
			drained = true
		}
	}
	time.Sleep(500 * time.Millisecond)
	log.Println("Client - Sending close message")
	_ = conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		time.Now().Add(time.Second*2))
}

// read is the only goroutine that reads the run's connections. When a read fails it closes the connection, reconnects
// and hands the new connection to the writer.
func (client *Client) read(stop <-chan struct{}, conn *websocket.Conn, conns chan<- *websocket.Conn) {
	defer client.runWg.Done()
	var highWatermark int = cap(client.readChannel) * 9 / 10
	var queueFull bool = false
	gen := client.connGen.Load()
	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			client.markClosed()
			_ = conn.Close()
			log.Printf("Client - Received message '%v'\n", err)
			if isStopped(stop) {
				return
			}
			// The workers skip what is still queued from the dropped connection from now on. Wait out the messages they
			// are handling, so no callback after onDisconnect carries data from that connection.
			gen = client.connGen.Add(1)
			client.workMu.Lock()
			client.workMu.Unlock()
			if client.onDisconnect != nil {
				client.onDisconnect()
			}
			if conn = client.reconnect(stop); conn == nil {
				return
			}
			select {
			case conns <- conn:
			case <-stop:
				return
			}
			log.Println("Client - Reconnected")
		} else if msgType == websocket.BinaryMessage {
			client.dataMsgCount.Add(1)
			select {
			case client.readChannel <- message{gen: gen, data: data}:
				if queueFull && len(client.readChannel) < highWatermark {
					queueFull = false
					log.Println("Client - read channel draining")
				}
			default:
				if !queueFull {
					log.Println("Client - read channel full")
					queueFull = true
				}
			}
		} else if msgType == websocket.TextMessage {
			client.txtMsgCount++
			log.Printf("Client - %s\n", string(data))
		}
	}
}

// Start connects and starts streaming, retrying until it is connected or stopped.
func (client *Client) Start() {
	_ = client.StartContext(context.Background())
}

// StartContext connects and starts streaming, retrying with the self-heal backoff until it is connected. If ctx is done
// or Stop is called first it gives up, aborting an authorization or a dial in flight, and returns ctx's error or
// ErrStopped; the client is not running then. A later StartContext replaces one that is still connecting, which returns
// ErrStopped. While the client is running it returns ErrAlreadyStarted.
func (client *Client) StartContext(ctx context.Context) error {
	client.lifecycleMu.Lock()
	if client.running {
		client.lifecycleMu.Unlock()
		return ErrAlreadyStarted
	}
	if client.stop != nil {
		close(client.stop)
	}
	stop := make(chan struct{})
	client.stop = stop
	client.lifecycleMu.Unlock()

	connectCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-connectCtx.Done():
		}
	}()
	// Keep dialing until connected: read() and write() need a connection, and reading from a client that never
	// connected dereferences a nil one in its own goroutine, which no caller can recover and crashes the process.
	var conn *websocket.Conn
	doBackoff(func() bool {
		conn = client.connectOnce(connectCtx)
		return conn != nil
	}, connectCtx.Done())

	client.lifecycleMu.Lock()
	defer client.lifecycleMu.Unlock()
	if conn == nil || client.stop != stop || ctx.Err() != nil {
		if conn != nil {
			_ = conn.Close() // connected just as the start was abandoned
		}
		if client.stop == stop {
			client.stop = nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return ErrStopped
	}
	client.running = true
	client.wsConn = conn
	conns := make(chan *websocket.Conn, 1)
	conns <- conn
	client.runWg.Add(client.workerCount + 2)
	for w := 0; w < client.workerCount; w++ {
		go func() {
			defer client.runWg.Done()
			client.work(stop)
		}()
	}
	go client.read(stop, conn, conns)
	go client.write(stop, conns)
	return nil
}

// OnDisconnect sets a function the client calls, on its read goroutine, whenever the connection drops before it
// reconnects. It runs once every callback for a message from the dropped connection has returned, and the messages
// still queued from it are dropped, so no callback after it carries data from that connection. Set it before starting
// the client.
func (client *Client) OnDisconnect(fn func()) {
	client.onDisconnect = fn
}

// Join subscribes to symbol. While the connection is down it is joined once the client reconnects.
func (client *Client) Join(symbol string) {
	s := strings.TrimSpace(symbol)
	if s != "" {
		client.subscriptionsMu.Lock()
		defer client.subscriptionsMu.Unlock()
		if !client.subscriptions[symbol] {
			client.subscriptions[symbol] = true
			if !client.isClosed {
				client.writeChannel <- client.composeJoinMsg(symbol)
			}
		}
	}
}

// JoinMany subscribes to symbols. While the connection is down they are joined once the client reconnects.
func (client *Client) JoinMany(symbols []string) {
	client.subscriptionsMu.Lock()
	defer client.subscriptionsMu.Unlock()
	for i := 0; i < len(symbols); i++ {
		s := strings.TrimSpace(symbols[i])
		if s != "" && !client.subscriptions[symbols[i]] {
			client.subscriptions[symbols[i]] = true
			if !client.isClosed {
				client.writeChannel <- client.composeJoinMsg(symbols[i])
			}
		}
	}
}

func (client *Client) JoinLobby() {
	client.subscriptionsMu.Lock()
	defer client.subscriptionsMu.Unlock()
	if !client.subscriptions["$FIREHOSE"] {
		client.subscriptions["$FIREHOSE"] = true
		if !client.isClosed {
			client.writeChannel <- client.composeJoinMsg("$FIREHOSE")
		}
	} else {
		log.Print("Client - lobby channel already joined")
	}
}

// LeaveAll unsubscribes from everything. While the connection is down there is nothing to send: the next connection
// only joins what is still subscribed.
func (client *Client) LeaveAll() {
	client.subscriptionsMu.Lock()
	defer client.subscriptionsMu.Unlock()
	for key := range client.subscriptions {
		if !client.isClosed {
			client.writeChannel <- client.composeLeaveMsg(key)
		}
		delete(client.subscriptions, key)
	}
}

func (client *Client) Leave(symbol string) {
	s := strings.TrimSpace(symbol)
	if s != "" {
		client.subscriptionsMu.Lock()
		defer client.subscriptionsMu.Unlock()
		if client.subscriptions[symbol] {
			if !client.isClosed {
				client.writeChannel <- client.composeLeaveMsg(symbol)
			}
			delete(client.subscriptions, symbol)
		}
	}
}

func (client *Client) LeaveMany(symbols []string) {
	for i := 0; i < len(symbols); i++ {
		client.Leave(symbols[i])
	}
}

func (client *Client) LeaveLobby(composeLeave func(string)) {
	client.subscriptionsMu.Lock()
	defer client.subscriptionsMu.Unlock()
	if client.subscriptions["$FIREHOSE"] {
		if !client.isClosed {
			client.writeChannel <- client.composeLeaveMsg("$FIREHOSE")
		}
		delete(client.subscriptions, "$FIREHOSE")
	}
}

// Stop leaves every subscription, stops the client and waits for all of its goroutines, including a pending reconnect,
// so the client can be started again. A StartContext still connecting returns ErrStopped.
func (client *Client) Stop() {
	log.Println("Client - Stopping...")
	client.LeaveAll()
	client.lifecycleMu.Lock()
	if client.stop != nil {
		close(client.stop)
		client.stop = nil
	}
	client.lifecycleMu.Unlock()

	// write() sends the close message and the server then closes the socket, ending read(); close it ourselves if the
	// server does not answer so a dead connection cannot hold Stop
	stopped := make(chan struct{})
	go func() {
		client.runWg.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(stopGracePeriod):
		client.closeNewestConn()
		<-stopped
	}
	client.closeNewestConn()
	client.lifecycleMu.Lock()
	client.wsConn = nil
	client.running = false
	client.lifecycleMu.Unlock()
	client.markClosed()
	// drop what the stopped run left queued so a later Start neither delivers stale messages nor sends stale leaves
	for {
		select {
		case <-client.readChannel:
		case <-client.writeChannel:
		default:
			//client.LogStats()
			log.Println("Client - Stopped")
			return
		}
	}
}

// closeNewestConn closes the running run's newest connection; read() closes the ones before it
func (client *Client) closeNewestConn() {
	client.lifecycleMu.Lock()
	defer client.lifecycleMu.Unlock()
	if client.wsConn != nil {
		_ = client.wsConn.Close()
	}
}

func (client *Client) LogStats() {
	log.Printf("Client - Data Message Count: %d, Queue Depth: %d", client.dataMsgCount.Load(), len(client.readChannel))
}
