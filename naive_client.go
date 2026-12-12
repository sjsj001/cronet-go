package cronet

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"math/rand"
	"net"
	"net/url"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/sagernet/cronet-go/pool"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	F "github.com/sagernet/sing/common/format"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var _ N.Dialer = (*NaiveClient)(nil)

type QUICCongestionControl string

const (
	QUICCongestionControlDefault QUICCongestionControl = ""
	QUICCongestionControlBBR     QUICCongestionControl = "TBBR"
	QUICCongestionControlBBRv2   QUICCongestionControl = "B2ON"
	// QUICHE selects Cubic on the QBIC tag only when the quic_default_to_bbr
	// reloadable flag is set, and Chromium builds it with that flag false; CQBC
	// is the client-only tag QuicSentPacketManager honors unconditionally.
	QUICCongestionControlCubic QUICCongestionControl = "CQBC"
	QUICCongestionControlReno  QUICCongestionControl = "RENO"
)

// h2MaxFrameSize is the SETTINGS_MAX_FRAME_SIZE a naive client announces. A Go
// h2 server, the naive server, writes each frame through crypto/tls as records
// of up to 16384 bytes, one write each: a 16384-byte DATA frame with its
// 9-byte header is a full record and a 9-byte one. At 64KB the server made 37%
// fewer writes and spent a quarter less CPU per byte sent (loopback); larger
// frames saved nothing more and would only coarsen how a relay interleaves
// streams on a slow link.
const h2MaxFrameSize = 64 * 1024

type clientState uint32

const (
	clientStateCreated clientState = iota
	clientStateStarting
	clientStateRunning
	clientStateClosing
	clientStateClosed
)

type NaiveClient struct {
	state                    atomic.Uint32
	ctx                      context.Context
	dialer                   N.Dialer
	logger                   logger.ContextLogger
	serverAddress            M.Socksaddr
	serverName               string
	serverURL                string
	authorization            string
	concurrency              int
	extraHeaders             map[string]string
	receiveWindow            uint64
	trustedRootCertificates  string
	dnsResolver              DNSResolverFunc
	echEnabled               bool
	echConfigList            []byte
	echQueryServerName       string
	echMutex                 sync.RWMutex
	testForceUDPLoopback     bool
	quicEnabled              bool
	quicCongestionControl    QUICCongestionControl
	quicSessionReceiveWindow uint64
	adaptive                 bool
	pools                    *pool.Allocator
	started                  chan struct{}
	singleEngine             bool
	engines                  []Engine
	streamEngines            []StreamEngine
	activeConnections        sync.WaitGroup
	engineAccess             sync.RWMutex
	proxyAccess              sync.Mutex
	proxyClosed              bool
	proxyWaitGroup           sync.WaitGroup
	proxyContext             context.Context
	proxyCancel              context.CancelFunc
	dialAccess               sync.Mutex
	dialWaitGroup            sync.WaitGroup
	dialContext              context.Context
	dialCancel               context.CancelFunc
}

type NaiveClientOptions struct {
	Context                  context.Context
	ServerAddress            M.Socksaddr
	ServerName               string
	Username                 string
	Password                 string
	InsecureConcurrency      int
	ReceiveWindow            uint64
	ExtraHeaders             map[string]string
	TrustedRootCertificates  string
	DNSResolver              DNSResolverFunc
	Logger                   logger.ContextLogger
	Dialer                   N.Dialer
	ECHEnabled               bool
	ECHConfigList            []byte
	ECHQueryServerName       string
	TestForceUDPLoopback     bool
	TestForceSingleEngine    bool
	QUIC                     bool
	QUICCongestionControl    QUICCongestionControl
	QUICSessionReceiveWindow uint64
}

func NewNaiveClient(config NaiveClientOptions) (*NaiveClient, error) {
	err := checkLibrary()
	if err != nil {
		return nil, err
	}
	if !config.ServerAddress.IsValid() {
		return nil, E.New("invalid server address")
	}
	if config.DNSResolver == nil {
		return nil, E.New("DNSResolver is required")
	}

	serverName := config.ServerName
	if serverName == "" {
		serverName = config.ServerAddress.AddrString()
	}

	serverURL := &url.URL{
		Scheme: "https",
		Host:   net.JoinHostPort(serverName, F.ToString(config.ServerAddress.Port)),
	}

	var authorization string
	if config.Username != "" {
		authorization = "Basic " + base64.StdEncoding.EncodeToString(
			[]byte(config.Username+":"+config.Password))
	}

	// No explicit concurrency means adaptive pools: grow on demand, shrink
	// when demand goes, capped by what this host's memory can buffer. An
	// explicit value keeps the fixed pool count it always meant — the escape
	// hatch every current deployment runs on. QUIC never pools (its streams
	// multiplex one connection natively), so it stays a fixed single.
	adaptive := config.InsecureConcurrency == 0 && !config.QUIC
	concurrency := config.InsecureConcurrency
	if concurrency < 1 {
		concurrency = 1
	}
	var pools *pool.Allocator
	if adaptive {
		pools = pool.NewAdaptive(pool.Cap(pool.TotalMemory(), effectiveH2ReceiveWindow(config.ReceiveWindow)))
	} else {
		pools = pool.NewFixed(concurrency)
	}

	ctx := config.Context
	if ctx == nil {
		ctx = context.Background()
	}

	dialer := config.Dialer
	if dialer == nil {
		dialer = N.SystemDialer
	}

	l := config.Logger
	if l == nil {
		l = logger.NOP()
	}

	return &NaiveClient{
		ctx:                      ctx,
		dialer:                   dialer,
		logger:                   l,
		serverAddress:            config.ServerAddress,
		serverName:               serverName,
		serverURL:                serverURL.String(),
		authorization:            authorization,
		extraHeaders:             config.ExtraHeaders,
		concurrency:              concurrency,
		trustedRootCertificates:  config.TrustedRootCertificates,
		dnsResolver:              config.DNSResolver,
		echEnabled:               config.ECHEnabled,
		echConfigList:            config.ECHConfigList,
		echQueryServerName:       config.ECHQueryServerName,
		testForceUDPLoopback:     config.TestForceUDPLoopback,
		singleEngine:             config.TestForceSingleEngine || runtime.GOOS == "ios",
		quicEnabled:              config.QUIC,
		quicCongestionControl:    config.QUICCongestionControl,
		receiveWindow:            config.ReceiveWindow,
		quicSessionReceiveWindow: config.QUICSessionReceiveWindow,
		adaptive:                 adaptive,
		pools:                    pools,
		started:                  make(chan struct{}),
	}, nil
}

// DefaultH2ReceiveWindow is the HTTP/2 session window a naive client uses when
// none is configured. Configuring it keeps that window and fixes it: streams
// are auto-tuned only when no window is configured.
func DefaultH2ReceiveWindow() uint64 {
	return effectiveH2ReceiveWindow(0)
}

// effectiveH2ReceiveWindow resolves the configured session window to what the
// engine will actually announce, defaults included — the pool cap must be
// derived from the real window, not from a zero that means "default".
func effectiveH2ReceiveWindow(configured uint64) uint64 {
	if configured != 0 {
		return configured
	}
	if runtime.GOOS == "ios" {
		return 4 * 1024 * 1024
	}
	return 128 * 1024 * 1024
}

// Pools reports how many isolated connections streams are currently spread
// over: the live pool count when adaptive, the fixed setting otherwise. For
// integration tests and diagnostics.
func (c *NaiveClient) Pools() int {
	if c.adaptive {
		return c.pools.InUse()
	}
	return c.concurrency
}

// proxyDialAddress maps what Chromium dials to the configured server. A DNS
// name resolves through our resolver to a fake server address, but Chromium
// dials an IP-literal TLS identity directly, so that one maps here too.
func (c *NaiveClient) proxyDialAddress(address string, port uint16) M.Socksaddr {
	destination := M.ParseSocksaddrHostPort(address, port)
	if slices.Contains(fakeServerAddresses, destination.Addr) {
		destination = c.serverAddress
		destination.Port = port
		return destination
	}
	if destination.IsIP() && port == c.serverAddress.Port && destination != c.serverAddress &&
		destination == M.ParseSocksaddrHostPort(c.serverName, port) {
		return c.serverAddress
	}
	return destination
}

func (c *NaiveClient) Start() error {
	if !c.state.CompareAndSwap(uint32(clientStateCreated), uint32(clientStateStarting)) {
		state := clientState(c.state.Load())
		switch state {
		case clientStateStarting:
			return errors.New("start already in progress")
		case clientStateRunning:
			return errors.New("already started")
		default:
			return net.ErrClosed
		}
	}

	var startError error
	var engines []Engine

	defer func() {
		if startError != nil {
			if c.proxyCancel != nil {
				c.proxyCancel()
			}
			for _, engine := range engines {
				engine.Shutdown()
				engine.Destroy()
			}
			c.state.Store(uint32(clientStateClosed))
			close(c.started)
		}
	}()

	proxyContext, proxyCancel := context.WithCancel(c.ctx)
	c.proxyContext = proxyContext
	c.proxyCancel = proxyCancel
	c.dialContext, c.dialCancel = context.WithCancel(proxyContext)

	dnsServerAddress := M.ParseSocksaddrHostPort("127.0.0.1", 53)
	serverNameAddress := M.ParseAddr(c.serverName)
	dnsResolver := wrapDNSResolverWithFakeServerAddress(c.dnsResolver, c.serverName)

	if c.echEnabled {
		echQueryServerName := c.echQueryServerName
		if echQueryServerName == "" {
			echQueryServerName = c.serverName
		}
		dnsResolver = wrapDNSResolverWithECH(dnsResolver, c.serverName, echQueryServerName, c.getECHConfigList, c.quicEnabled, c.logger)
	}

	tcpDialer := Dialer(func(address string, port uint16) int {
		dialContext, loaded := c.beginDial()
		if !loaded {
			return NetErrorAborted.Code()
		}
		defer c.dialWaitGroup.Done()

		if address == dnsServerAddress.AddrString() && port == dnsServerAddress.Port {
			fd, conn, err := createSocketPair()
			if err != nil {
				c.logger.ErrorContext(c.ctx, "socket pair failed: ", err)
				return NetErrorConnectionFailed.Code()
			}

			go func() {
				_ = serveDNSStreamConn(proxyContext, conn, dnsResolver)
			}()

			return fd
		}

		destination := c.proxyDialAddress(address, port)
		c.logger.DebugContext(c.ctx, "open TCP connection to ", destination)
		conn, err := c.dialer.DialContext(dialContext, N.NetworkTCP, destination)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				// The client is closing and cancelled the dial: nothing failed.
				c.logger.DebugContext(c.ctx, "open TCP connection to ", destination, ": ", err)
			} else {
				c.logger.ErrorContext(c.ctx, "open TCP connection to ", destination, ": ", err)
				c.pools.DialFailed()
			}
			return toNetError(err).Code()
		}

		if tcpConn, ok := N.CastReader[*net.TCPConn](conn); ok {
			fd, duplicateError := dupSocketFD(tcpConn)
			if duplicateError == nil {
				conn.Close()
				return fd
			}
		}

		c.logger.DebugContext(c.ctx, "relaying TCP connection to ", destination)
		if !c.beginRelay() {
			conn.Close()
			return NetErrorAborted.Code()
		}
		fd, pipeConn, err := createSocketPair()
		if err != nil {
			c.proxyWaitGroup.Done()
			c.logger.ErrorContext(c.ctx, "socket pair failed: ", err)
			conn.Close()
			return NetErrorConnectionFailed.Code()
		}

		go func() {
			defer c.proxyWaitGroup.Done()
			bufio.CopyConn(proxyContext, conn, pipeConn)
			conn.Close()
			pipeConn.Close()
		}()

		return fd
	})

	udpDialer := UDPDialer(func(address string, port uint16) (fd int, localAddress string, localPort uint16, onClose func()) {
		dialContext, loaded := c.beginDial()
		if !loaded {
			return NetErrorAborted.Code(), "", 0, nil
		}
		defer c.dialWaitGroup.Done()

		if address == dnsServerAddress.AddrString() && port == dnsServerAddress.Port {
			fd, conn, err := createPacketSocketPair(c.testForceUDPLoopback)
			if err != nil {
				c.logger.ErrorContext(c.ctx, "socket pair failed: ", err)
				return NetErrorConnectionFailed.Code(), "", 0, nil
			}
			localAddr := M.SocksaddrFromNet(conn.LocalAddr())
			if localAddr.IsValid() {
				localAddress = localAddr.AddrString()
				localPort = localAddr.Port
			}

			dnsContext, dnsCancel := context.WithCancel(proxyContext)
			go func() {
				defer dnsCancel()
				_ = serveDNSPacketConn(dnsContext, conn, dnsResolver)
			}()

			return fd, localAddress, localPort, dnsCancel
		}

		destination := M.ParseSocksaddrHostPort(address, port)
		isFakeServerAddress := slices.Contains(fakeServerAddresses, destination.Addr)
		// Chromium skips AAAA queries unless a UDP connect to
		// [2001:4860:4860::8888]:443 through the custom dialer succeeds; with no
		// local address reported, the socket reports the peer address as local,
		// which passes the reachability check.
		if !c.quicEnabled || !isFakeServerAddress && destination.Addr != serverNameAddress {
			fd, conn, err := createPacketSocketPair(c.testForceUDPLoopback)
			if err != nil {
				c.logger.ErrorContext(c.ctx, "socket pair failed: ", err)
				return NetErrorConnectionFailed.Code(), "", 0, nil
			}
			conn.Close()
			return fd, "", 0, nil
		}
		destination = c.proxyDialAddress(address, port)
		c.logger.DebugContext(c.ctx, "open UDP connection to ", destination)
		conn, err := c.dialer.DialContext(dialContext, N.NetworkUDP, destination)
		if err != nil {
			c.logger.ErrorContext(c.ctx, "open UDP connection to ", destination, ": ", err)
			return toNetError(err).Code(), "", 0, nil
		}

		localAddr := M.SocksaddrFromNet(conn.LocalAddr())
		if localAddr.IsValid() {
			localAddress = localAddr.AddrString()
			localPort = localAddr.Port
		}

		if udpConn, ok := N.CastReader[*net.UDPConn](conn); ok {
			fd, duplicateError := dupSocketFD(udpConn)
			if duplicateError == nil {
				conn.Close()
				return fd, localAddress, localPort, nil
			}
		}

		c.logger.DebugContext(c.ctx, "relaying UDP connection to ", destination)
		if !c.beginRelay() {
			conn.Close()
			return NetErrorAborted.Code(), "", 0, nil
		}
		fd, pipeConn, err := createPacketSocketPair(c.testForceUDPLoopback)
		if err != nil {
			c.proxyWaitGroup.Done()
			c.logger.ErrorContext(c.ctx, "socket pair failed: ", err)
			conn.Close()
			return NetErrorConnectionFailed.Code(), "", 0, nil
		}

		remoteAddress := M.SocksaddrFromNet(conn.RemoteAddr())
		packetConn := bufio.NewUnbindPacketConn(conn)
		pipePacketConn := bufio.NewUnbindPacketConnWithAddr(pipeConn.(net.Conn), remoteAddress)

		relayContext, relayCancel := context.WithCancel(proxyContext)
		go func() {
			defer c.proxyWaitGroup.Done()
			defer relayCancel()
			_ = bufio.CopyPacketConn(relayContext, packetConn, pipePacketConn)
		}()

		return fd, localAddress, localPort, relayCancel
	})

	// An engine per pool only for QUIC, where upstream implemented fixed
	// concurrency that way. Fixed h2 concurrency keys its N sessions inside
	// one engine instead — exactly what the adaptive mode and iOS already
	// do. An engine is a set of native threads with their own malloc arenas,
	// never returned once grown; a 2GB relay running a dozen naive outbounds
	// at N=4 would start N times the engines it runs today, and that arena
	// floor is what got its entry process OOM-killed under a bulk download.
	engineCount := 1
	if c.concurrency > 1 && !c.singleEngine && c.quicEnabled {
		engineCount = c.concurrency
	}
	for i := 0; i < engineCount; i++ {
		var engine Engine
		engine, startError = c.startEngine(tcpDialer, udpDialer, dnsServerAddress)
		if startError != nil {
			return startError
		}
		engines = append(engines, engine)
	}

	c.engines = engines
	c.streamEngines = common.Map(engines, Engine.StreamEngine)

	c.state.Store(uint32(clientStateRunning))
	close(c.started)
	return nil
}

func (c *NaiveClient) startEngine(tcpDialer Dialer, udpDialer UDPDialer, dnsServerAddress M.Socksaddr) (Engine, error) {
	engine := NewEngine()
	destroyEngine := func() {
		engine.Shutdown()
		engine.Destroy()
	}

	if c.trustedRootCertificates != "" {
		if !engine.SetTrustedRootCertificates(c.trustedRootCertificates) {
			destroyEngine()
			return Engine{}, E.New("failed to set trusted CA certificates")
		}
	}

	engine.SetDialer(tcpDialer)
	engine.SetUDPDialer(udpDialer)

	params := NewEngineParams()
	if c.quicEnabled {
		params.SetEnableQuic(true)
	} else {
		params.SetEnableQuic(false)
		params.SetEnableHTTP2(true)
	}

	paramsError := params.SetAsyncDNS(true)
	if paramsError == nil {
		paramsError = params.SetDNSServerOverride([]string{dnsServerAddress.String()})
	}
	if paramsError == nil {
		paramsError = params.SetUseDnsHttpsSvcb(c.echEnabled)
	}
	if paramsError == nil {
		if c.quicEnabled {
			streamReceiveWindow := c.receiveWindow
			if streamReceiveWindow == 0 {
				streamReceiveWindow = 6 * 1024 * 1024
			}
			sessionReceiveWindow := c.quicSessionReceiveWindow
			if sessionReceiveWindow == 0 {
				sessionReceiveWindow = 15 * 1024 * 1024
			}
			paramsError = params.SetQUICOptions("", string(c.quicCongestionControl), streamReceiveWindow, sessionReceiveWindow)
		} else {
			receiveWindow := effectiveH2ReceiveWindow(c.receiveWindow)
			// Auto-tuned unless a window is configured, which is then the
			// fixed window as before: the RTT is the one of the TCP socket the
			// dialer handed over, which through a SOCKS or HTTP detour is only
			// the hop to that proxy.
			paramsError = params.SetHTTP2Options(receiveWindow, receiveWindow/2, c.receiveWindow == 0, h2MaxFrameSize)
		}
	}
	if paramsError == nil {
		paramsError = params.SetSocketPoolOptions(2048, 2048, 2040)
	}
	if paramsError != nil {
		params.Destroy()
		destroyEngine()
		return Engine{}, paramsError
	}

	result := engine.StartWithParams(params)
	params.Destroy()
	if result != ResultSuccess {
		destroyEngine()
		return Engine{}, E.New("failed to start engine: ", int(result))
	}
	return engine, nil
}

func (c *NaiveClient) Engine() Engine {
	if clientState(c.state.Load()) != clientStateRunning {
		return Engine{}
	}
	return c.engines[0]
}

func (c *NaiveClient) CloseAllConnections() {
	c.engineAccess.RLock()
	defer c.engineAccess.RUnlock()
	if clientState(c.state.Load()) != clientStateRunning {
		return
	}
	c.dialAccess.Lock()
	c.dialCancel()
	c.dialContext, c.dialCancel = context.WithCancel(c.proxyContext)
	c.dialAccess.Unlock()
	for _, engine := range c.engines {
		engine.CloseAllConnections()
	}
}

func (c *NaiveClient) DialEarly(ctx context.Context, destination M.Socksaddr) (NaiveConn, error) {
	state := clientState(c.state.Load())
	switch state {
	case clientStateRunning:
	case clientStateClosed, clientStateClosing:
		return nil, net.ErrClosed
	default:
		select {
		case <-c.started:
			if clientState(c.state.Load()) != clientStateRunning {
				return nil, net.ErrClosed
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.ctx.Done():
			return nil, c.ctx.Err()
		}
	}
	headers := map[string]string{
		"-connect-authority": destination.String(),
		"Padding":            generatePaddingHeader(),
	}
	if c.authorization != "" {
		headers["proxy-authorization"] = c.authorization
	}
	if c.quicEnabled {
		headers["-force-quic"] = "true"
	}
	for key, value := range c.extraHeaders {
		headers[key] = value
	}

	c.engineAccess.RLock()
	defer c.engineAccess.RUnlock()
	if clientState(c.state.Load()) != clientStateRunning {
		return nil, net.ErrClosed
	}
	stream := c.allocate(destination.String(), headers)
	conn, err := c.startStream(ctx, headers, stream)
	if err != nil {
		stream.Release()
		// A synchronous Start failure means nothing reached the wire, so one
		// clean retry costs nothing. (The idled-out-session race surfaces
		// asynchronously and is DialContext's retry to make.)
		stream = c.allocate(destination.String(), headers)
		conn, err = c.startStream(ctx, headers, stream)
		if err != nil {
			stream.Release()
			return nil, err
		}
	}
	conn.abortContext = c.loadDialContext()
	trackedConn := &trackedNaiveConn{
		NaiveConn:  NewNaiveConn(ctx, conn, c.logger),
		client:     c,
		conn:       conn,
		poolStream: stream,
	}
	c.activeConnections.Add(1)
	conn.setOnTerminate(trackedConn.release)
	return trackedConn, nil
}

// allocate opens the warm-up a stream comes with, to a .probe.arpa name a
// sing-box naive server answers without dialing; engineAccess is held, so the
// warm-up is counted before Close passes its barrier.
func (c *NaiveClient) allocate(destination string, headers map[string]string) *pool.Stream {
	stream := c.pools.Allocate(destination)
	warmup := stream.Warmup()
	if warmup == nil {
		return stream
	}
	headers = maps.Clone(headers)
	headers["-connect-authority"] = F.ToString(rand.Uint64(), ".probe.arpa:443")
	conn, err := c.startStream(c.ctx, headers, warmup)
	if err != nil {
		warmup.Release()
		return stream
	}
	tracked := &trackedNaiveConn{client: c, conn: conn, poolStream: warmup}
	c.activeConnections.Add(1)
	go func() {
		_ = conn.WaitReady(c.ctx)
		conn.Close()
		tracked.release()
	}()
	return stream
}

func (c *NaiveClient) startStream(ctx context.Context, headers map[string]string, stream *pool.Stream) (*BidirectionalConn, error) {
	streamEngine := c.streamEngines[0]
	if c.adaptive || c.concurrency > 1 {
		if len(c.streamEngines) > 1 {
			// One engine per pool: the engine set is only ever built for fixed
			// QUIC concurrency, where the pool ceiling is the engine count, so
			// the pool index is the engine index. Separate engines already
			// separate the sessions — keying on top would split each engine
			// again.
			streamEngine = c.streamEngines[stream.Pool()]
		} else {
			// With one engine every stream is keyed, pool 0 included — adaptive,
			// fixed h2 and iOS alike: an unkeyed session and a pool-0 session
			// are distinct Chromium session keys and would coexist as two
			// connections. cronet consumes the header before anything reaches
			// the wire, and requires it to parse as a URL — an opaque site is a
			// process-level CHECK.
			headers["-network-isolation-key"] = F.ToString("https://pool-", stream.Pool(), ":443")
		}
	}
	conn := streamEngine.CreateConn(ctx, c.logger, true, false)
	conn.setOnTraffic(stream.Note)
	conn.setOnReady(stream.Connected)
	err := conn.Start("CONNECT", c.serverURL, headers, 0, false)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (c *NaiveClient) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if N.NetworkName(network) != N.NetworkTCP {
		return nil, os.ErrInvalid
	}
	conn, err := c.DialEarly(ctx, destination)
	if err != nil {
		return nil, err
	}
	err = conn.HandshakeContext(ctx)
	if err == nil {
		return conn, nil
	}
	conn.Close()
	var handshakeErr *HandshakeError
	if errors.As(err, &handshakeErr) || ctx.Err() != nil {
		// The proxy answered — that verdict is deterministic, retrying it is
		// hammering. Only transport deaths below get a second dial.
		return nil, err
	}
	// The connection never left this function and carried no payload, so a
	// transport failure — a session the server idled out mid-dial included —
	// is free to retry once on a fresh stream.
	conn, err = c.DialEarly(ctx, destination)
	if err != nil {
		return nil, err
	}
	err = conn.HandshakeContext(ctx)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func (c *NaiveClient) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

func (c *NaiveClient) Close() error {
	for {
		state := clientState(c.state.Load())
		switch state {
		case clientStateCreated:
			if c.state.CompareAndSwap(uint32(clientStateCreated), uint32(clientStateClosed)) {
				close(c.started)
				return nil
			}

		case clientStateStarting:
			select {
			case <-c.started:
				continue
			case <-c.ctx.Done():
				return c.ctx.Err()
			}

		case clientStateRunning:
			if !c.state.CompareAndSwap(uint32(clientStateRunning), uint32(clientStateClosing)) {
				continue
			}
			return c.doClose()

		case clientStateClosing:
			return nil

		case clientStateClosed:
			return net.ErrClosed
		}
	}
}

func (c *NaiveClient) doClose() error {
	c.dialAccess.Lock()
	c.proxyCancel()
	c.dialAccess.Unlock()
	c.dialWaitGroup.Wait()

	// Engine users hold engineAccess shared from their Running check until
	// done with the engine (a dial: until its stream is counted). The state
	// left Running, so past this barrier none reaches a destroyed engine or
	// races Add with Wait. It follows proxyCancel, which unblocks a network
	// thread stuck dialing that such a holder may be waiting on.
	c.engineAccess.Lock()
	c.engineAccess.Unlock()

	for _, engine := range c.engines {
		engine.CloseAllConnections()
	}
	c.proxyAccess.Lock()
	c.proxyClosed = true
	c.proxyAccess.Unlock()
	c.proxyWaitGroup.Wait()
	c.activeConnections.Wait()
	for _, engine := range c.engines {
		engine.Shutdown()
		engine.Destroy()
	}

	c.state.Store(uint32(clientStateClosed))
	return nil
}

func (c *NaiveClient) loadDialContext() context.Context {
	c.dialAccess.Lock()
	defer c.dialAccess.Unlock()
	return c.dialContext
}

func (c *NaiveClient) beginDial() (context.Context, bool) {
	c.dialAccess.Lock()
	defer c.dialAccess.Unlock()
	if c.proxyContext.Err() != nil {
		return nil, false
	}
	c.dialWaitGroup.Add(1)
	return c.dialContext, true
}

// beginRelay counts a relay into proxyWaitGroup, or reports false once doClose
// has begun its Wait. The dialers run on Cronet's threads, a TCP dial on a
// thread pool thread that can outlive the engine, so one can finish while
// doClose waits, and an Add from zero must not race that Wait.
func (c *NaiveClient) beginRelay() bool {
	c.proxyAccess.Lock()
	defer c.proxyAccess.Unlock()
	if c.proxyClosed {
		return false
	}
	c.proxyWaitGroup.Add(1)
	return true
}

func (c *NaiveClient) getECHConfigList() []byte {
	c.echMutex.RLock()
	defer c.echMutex.RUnlock()
	return c.echConfigList
}

type trackedNaiveConn struct {
	NaiveConn
	client     *NaiveClient
	conn       *BidirectionalConn
	poolStream *pool.Stream
	closeOnce  sync.Once
}

func (c *trackedNaiveConn) release() {
	c.closeOnce.Do(func() {
		if c.conn.failedToConnect() {
			c.poolStream.ReleaseUnconnected()
		} else {
			c.poolStream.Release()
		}
		c.client.activeConnections.Done()
	})
}

func (c *trackedNaiveConn) Close() error {
	c.release()
	return c.NaiveConn.Close()
}

func (c *trackedNaiveConn) Upstream() any {
	return c.NaiveConn
}

func (c *trackedNaiveConn) ReaderReplaceable() bool {
	return true
}

func (c *trackedNaiveConn) WriterReplaceable() bool {
	return true
}
