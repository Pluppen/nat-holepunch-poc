package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	MsgTypeRegister          = "register"
	MsgTypeClientList        = "client_list"
	MsgTypeConnect           = "connect"
	MsgTypeConnectResp       = "connect_resp"
	MsgTypePunch             = "punch"
	MsgTypePunchAck          = "punch_ack"
	MsgTypeData              = "data"
	MsgTypeConnectionTest    = "conn_test"
	MsgTypeConnectionTestAck = "conn_test_ack"
)

type PeerInfo struct {
	ID         string `json:"id"`
	LocalAddr  string `json:"local_addr"`
	PublicAddr string `json:"public_addr"`
	LastSeen   int64  `json:"last_seen"`
	NATType    string `json:"nat_type,omitempty"`
}

type DirectConnection struct {
	PeerID       string
	RemoteAddr   *net.UDPAddr
	LastActivity time.Time
	Established  bool
}

type Message struct {
	Type      string      `json:"type"`
	From      string      `json:"from"`
	To        string      `json:"to,omitempty"`
	Data      interface{} `json:"data,omitempty"`
	Payload   []byte      `json:"payload,omitempty"`
	Timestamp int64       `json:"timestamp,omitempty"`
}

type Server struct {
	peers map[string]*PeerInfo
	mutex sync.RWMutex
	conn  *net.UDPConn
}

type Client struct {
	id            string
	localAddr     *net.UDPAddr
	publicAddr    *net.UDPAddr
	serverAddr    *net.UDPAddr
	conn          *net.UDPConn
	peers         map[string]*PeerInfo
	directConns   map[string]*DirectConnection
	mutex         sync.RWMutex
	punchingPeers map[string]bool
}

func NewServer(addr string) (*Server, error) {
	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}

	return &Server{
		peers: make(map[string]*PeerInfo),
		conn:  conn,
	}, nil
}

func (s *Server) Start() error {
	fmt.Printf("Server listening on %s\n", s.conn.LocalAddr())

	for {
		buffer := make([]byte, 4096)
		n, clientAddr, err := s.conn.ReadFromUDP(buffer)
		if err != nil {
			log.Printf("Error reading UDP message: %v", err)
			continue
		}

		go s.handleMessage(buffer[:n], clientAddr)
	}
}

func (s *Server) handleMessage(data []byte, clientAddr *net.UDPAddr) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		log.Printf("Error unmarshaling message: %v", err)
		return
	}

	switch msg.Type {
	case MsgTypeRegister:
		s.handleRegister(&msg, clientAddr)
	case MsgTypeConnect:
		s.handleConnect(&msg)
	case MsgTypePunch:
		s.handlePunch(&msg, clientAddr)
	}
}

func (s *Server) handleRegister(msg *Message, clientAddr *net.UDPAddr) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	peer := &PeerInfo{
		ID:         msg.From,
		PublicAddr: clientAddr.String(),
		LastSeen:   time.Now().Unix(),
	}

	if localAddr, ok := msg.Data.(string); ok {
		peer.LocalAddr = localAddr
	}

	s.peers[msg.From] = peer
	fmt.Printf("Registered peer %s: local=%s, public=%s\n",
		peer.ID, peer.LocalAddr, peer.PublicAddr)

	// Send out new peer list to every client
	for p, v := range s.peers {
		response := Message{
			Type: MsgTypeClientList,
			Data: s.getPeerList(p),
		}

		responseData, _ := json.Marshal(response)
		peerClientAddr, err := net.ResolveUDPAddr("udp", v.PublicAddr)
		if err != nil {
			log.Printf("Error resolving peer address to UDPAddr data type: %v", err)
			continue
		}
		s.conn.WriteToUDP(responseData, peerClientAddr)
	}
}

func (s *Server) handleConnect(msg *Message) {
	s.mutex.RLock()
	targetPeer, exists := s.peers[msg.To]
	sourcePeer, sourceExists := s.peers[msg.From]
	s.mutex.RUnlock()

	if !exists || !sourceExists {
		return
	}

	// Forward connection request to target peer
	targetAddr, _ := net.ResolveUDPAddr("udp", targetPeer.PublicAddr)

	response := Message{
		Type: MsgTypeConnectResp,
		From: msg.From,
		To:   msg.To,
		Data: sourcePeer,
	}

	responseData, _ := json.Marshal(response)
	s.conn.WriteToUDP(responseData, targetAddr)
}

func (s *Server) handlePunch(msg *Message, clientAddr *net.UDPAddr) {
	if msg.To != "" {
		s.mutex.RLock()
		targetPeer, exists := s.peers[msg.To]
		s.mutex.RUnlock()

		if exists {
			targetAddr, _ := net.ResolveUDPAddr("udp", targetPeer.PublicAddr)
			data, _ := json.Marshal(msg)
			s.conn.WriteToUDP(data, targetAddr)
		}
	}
}

func (s *Server) getPeerList(excludeID string) []*PeerInfo {
	var peers []*PeerInfo
	for id, peer := range s.peers {
		if id != excludeID {
			peers = append(peers, peer)
		}
	}
	return peers
}

func NewClient(id, serverAddr string) (*Client, error) {
	serverUDPAddr, err := net.ResolveUDPAddr("udp", serverAddr)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return nil, err
	}

	return &Client{
		id:            id,
		localAddr:     conn.LocalAddr().(*net.UDPAddr),
		serverAddr:    serverUDPAddr,
		conn:          conn,
		peers:         make(map[string]*PeerInfo),
		directConns:   make(map[string]*DirectConnection),
		punchingPeers: make(map[string]bool),
	}, nil
}

func (c *Client) Start() error {
	// Register with server
	if err := c.register(); err != nil {
		return err
	}

	// Start message handling
	go c.handleMessages()

	// Start connection maintenance
	go c.maintainConnections()

	return nil
}

func (c *Client) register() error {
	msg := Message{
		Type: MsgTypeRegister,
		From: c.id,
		Data: c.localAddr.String(),
	}

	data, _ := json.Marshal(msg)
	_, err := c.conn.WriteToUDP(data, c.serverAddr)
	return err
}

func (c *Client) handleMessages() {
	for {
		buffer := make([]byte, 4096)
		n, addr, err := c.conn.ReadFromUDP(buffer)
		if err != nil {
			continue
		}

		var msg Message
		if err := json.Unmarshal(buffer[:n], &msg); err != nil {
			continue
		}

		// Check if this is from a direct peer connection
		isDirectConnection := c.isDirectConnection(addr)

		switch msg.Type {
		case MsgTypeClientList:
			c.handleClientList(&msg)
		case MsgTypeConnectResp:
			c.handleConnectResponse(&msg)
		case MsgTypePunch:
			c.handlePunch(&msg, addr)
		case MsgTypePunchAck:
			fmt.Printf("[ACK] Received ACK from %v", msg.From)
			c.handlePunchAck(&msg, addr)
		case MsgTypeConnectionTest:
			c.handleConnectionTest(&msg, addr)
		case MsgTypeConnectionTestAck:
			c.handleConnectionTestAck(&msg, addr)
		case MsgTypeData:
			if isDirectConnection {
				fmt.Printf("[DIRECT] Received data from %s: %s\n", msg.From, string(msg.Payload))
			} else {
				fmt.Printf("[RELAYED] Received data from %s: %s\n", msg.From, string(msg.Payload))
			}
		}
	}
}

func (c *Client) isDirectConnection(addr *net.UDPAddr) bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	for _, conn := range c.directConns {
		if conn.RemoteAddr != nil && conn.RemoteAddr.String() == addr.String() && conn.Established {
			return true
		}
	}
	return false
}

func (c *Client) handleClientList(msg *Message) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if peersData, ok := msg.Data.([]interface{}); ok {
		for _, peerData := range peersData {
			if peerMap, ok := peerData.(map[string]interface{}); ok {
				peer := &PeerInfo{
					ID:         peerMap["id"].(string),
					LocalAddr:  peerMap["local_addr"].(string),
					PublicAddr: peerMap["public_addr"].(string),
				}
				c.peers[peer.ID] = peer
				fmt.Printf("🔍 Discovered peer: %s (%s)\n", peer.ID, peer.PublicAddr)
			}
		}
	}
}

func (c *Client) handleConnectResponse(msg *Message) {
	if peerData, ok := msg.Data.(map[string]interface{}); ok {
		peer := &PeerInfo{
			ID:         peerData["id"].(string),
			LocalAddr:  peerData["local_addr"].(string),
			PublicAddr: peerData["public_addr"].(string),
		}
		go c.performUDPHolePunching(peer)
	}
}

func (c *Client) handlePunch(msg *Message, addr *net.UDPAddr) {
	// Send acknowledgment
	response := Message{
		Type:      MsgTypePunchAck,
		From:      c.id,
		To:        msg.From,
		Timestamp: time.Now().Unix(),
	}

	data, _ := json.Marshal(response)
	c.conn.WriteToUDP(data, addr)

	// Update/create direct connection
	c.updateDirectConnection(msg.From, addr)
}

func (c *Client) handlePunchAck(msg *Message, addr *net.UDPAddr) {
	// Update/create direct connection
	c.updateDirectConnection(msg.From, addr)

	// Test the connection
	go c.testDirectConnection(msg.From, addr)
}

func (c *Client) handleConnectionTest(msg *Message, addr *net.UDPAddr) {
	response := Message{
		Type:      MsgTypeConnectionTestAck,
		From:      c.id,
		To:        msg.From,
		Timestamp: time.Now().Unix(),
	}

	data, _ := json.Marshal(response)
	c.conn.WriteToUDP(data, addr)

	// Mark connection as established
	c.markConnectionEstablished(msg.From, addr)
}

func (c *Client) handleConnectionTestAck(msg *Message, addr *net.UDPAddr) {
	// Mark connection as established
	c.markConnectionEstablished(msg.From, addr)
}

func (c *Client) updateDirectConnection(peerID string, addr *net.UDPAddr) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if conn, exists := c.directConns[peerID]; exists {
		conn.RemoteAddr = addr
		conn.LastActivity = time.Now()
	} else {
		c.directConns[peerID] = &DirectConnection{
			PeerID:       peerID,
			RemoteAddr:   addr,
			LastActivity: time.Now(),
			Established:  false,
		}
	}
}

func (c *Client) markConnectionEstablished(peerID string, addr *net.UDPAddr) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if conn, exists := c.directConns[peerID]; exists {
		conn.Established = true
		conn.RemoteAddr = addr
		conn.LastActivity = time.Now()
	} else {
		c.directConns[peerID] = &DirectConnection{
			PeerID:       peerID,
			RemoteAddr:   addr,
			LastActivity: time.Now(),
			Established:  true,
		}
	}

	// Remove from punching list
	delete(c.punchingPeers, peerID)
}

func (c *Client) testDirectConnection(peerID string, addr *net.UDPAddr) {
	msg := Message{
		Type:      MsgTypeConnectionTest,
		From:      c.id,
		To:        peerID,
		Timestamp: time.Now().Unix(),
	}

	data, _ := json.Marshal(msg)
	c.conn.WriteToUDP(data, addr)
}

// UDP Hole Punching implementation
func (c *Client) ConnectToPeer(peerID string) error {
	c.mutex.Lock()
	if c.punchingPeers[peerID] {
		c.mutex.Unlock()
		return fmt.Errorf("already attempting to connect to %s", peerID)
	}
	c.punchingPeers[peerID] = true
	c.mutex.Unlock()

	c.mutex.RLock()
	peer, exists := c.peers[peerID]
	c.mutex.RUnlock()

	if !exists {
		c.mutex.Lock()
		delete(c.punchingPeers, peerID)
		c.mutex.Unlock()
		return fmt.Errorf("peer %s not found", peerID)
	}

	// Check if we already have a direct connection
	c.mutex.RLock()
	if conn, exists := c.directConns[peerID]; exists && conn.Established {
		c.mutex.RUnlock()
		fmt.Printf("✅ Already connected to %s\n", peerID)
		c.mutex.Lock()
		delete(c.punchingPeers, peerID)
		c.mutex.Unlock()
		return nil
	}
	c.mutex.RUnlock()

	msg := Message{
		Type: MsgTypeConnect,
		From: c.id,
		To:   peerID,
	}

	data, _ := json.Marshal(msg)
	c.conn.WriteToUDP(data, c.serverAddr)

	// Start hole punching
	go c.performUDPHolePunching(peer)

	return nil
}

func (c *Client) performUDPHolePunching(peer *PeerInfo) {
	addresses := []string{peer.PublicAddr, peer.LocalAddr}

	fmt.Printf("🕳️  Starting hole punching with %s...\n", peer.ID)

	for _, addrStr := range addresses {
		if addrStr == "" {
			continue
		}
		addr, err := net.ResolveUDPAddr("udp", addrStr)
		if err != nil {
			continue
		}

		go c.sendPunchPackets(addr, peer.ID)
	}
}

func (c *Client) sendPunchPackets(addr *net.UDPAddr, peerID string) {
	msg := Message{
		Type:      MsgTypePunch,
		From:      c.id,
		To:        peerID,
		Timestamp: time.Now().Unix(),
	}

	data, _ := json.Marshal(msg)

	// Send multiple punch packets
	for i := 0; i < 10; i++ {
		c.conn.WriteToUDP(data, addr)
		time.Sleep(100 * time.Millisecond)
	}
}

func (c *Client) maintainConnections() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		c.mutex.Lock()
		now := time.Now()
		for peerID, conn := range c.directConns {
			// Remove stale connections
			if now.Sub(conn.LastActivity) > 2*time.Minute {
				fmt.Printf("Removing stale connection to %s\n", peerID)
				delete(c.directConns, peerID)
			} else if conn.Established {
				// Send keepalive
				go c.sendKeepalive(peerID, conn.RemoteAddr)
			}
		}
		c.mutex.Unlock()
	}
}

func (c *Client) sendKeepalive(peerID string, addr *net.UDPAddr) {
	msg := Message{
		Type:      MsgTypeConnectionTest,
		From:      c.id,
		To:        peerID,
		Timestamp: time.Now().Unix(),
	}

	data, _ := json.Marshal(msg)
	c.conn.WriteToUDP(data, addr)
}

// Enhanced SendData that uses direct connection when available
func (c *Client) SendData(peerID string, data []byte) error {
	c.mutex.RLock()
	directConn, hasDirectConn := c.directConns[peerID]
	peer, peerExists := c.peers[peerID]
	c.mutex.RUnlock()

	if !peerExists {
		return fmt.Errorf("peer %s not found", peerID)
	}

	msg := Message{
		Type:      MsgTypeData,
		From:      c.id,
		To:        peerID,
		Payload:   data,
		Timestamp: time.Now().Unix(),
	}

	msgData, _ := json.Marshal(msg)

	// Try direct connection first
	if hasDirectConn && directConn.Established && directConn.RemoteAddr != nil {
		_, err := c.conn.WriteToUDP(msgData, directConn.RemoteAddr)
		if err == nil {
			// Update last activity
			c.mutex.Lock()
			directConn.LastActivity = time.Now()
			c.mutex.Unlock()
			return nil
		}
		fmt.Printf("Direct send failed, falling back to server relay\n")
	}

	// Fallback to server relay
	addr, err := net.ResolveUDPAddr("udp", peer.PublicAddr)
	if err != nil {
		return err
	}

	_, err = c.conn.WriteToUDP(msgData, addr)
	return err
}

func (c *Client) RunCLI() {
	reader := bufio.NewReader(os.Stdin)

	for {
		fmt.Print("> ")
		command, _ := reader.ReadString('\n')
		command = strings.TrimSpace(command)
		parts := strings.Fields(command)

		if len(parts) == 0 {
			continue
		}

		switch parts[0] {
		case "list":

			c.mutex.RLock()
			fmt.Println("\nKnown peers:")
			for id, peer := range c.peers { // TODO: This state should not be kept in client
				status := "🔴 Not connected"
				if conn, exists := c.directConns[id]; exists {
					if conn.Established {
						status = "🟢 Direct connection"
					} else {
						status = "🟡 Connecting..."
					}
				}
				fmt.Printf("  %s: %s (local: %s) %s\n", id, peer.PublicAddr, peer.LocalAddr, status)
			}
			c.mutex.RUnlock()

		case "connections":
			c.mutex.RLock()
			fmt.Println("\n🔗 Direct connections:")
			if len(c.directConns) == 0 {
				fmt.Println("  No direct connections")
			}
			for id, conn := range c.directConns {
				status := "🟡 Establishing"
				if conn.Established {
					status = "🟢 Established"
				}
				fmt.Printf("  %s: %s %s (last: %s)\n",
					id, conn.RemoteAddr.String(), status,
					time.Since(conn.LastActivity).Truncate(time.Second))
			}
			c.mutex.RUnlock()

		case "connect":
			if len(parts) != 2 {
				fmt.Println("Usage: connect <peer_id>")
				continue
			}
			if err := c.ConnectToPeer(parts[1]); err != nil {
				fmt.Printf("Error connecting: %v\n", err)
			}

		case "send":
			if len(parts) < 3 {
				fmt.Println("Usage: send <peer_id> <message>")
				continue
			}
			message := strings.Join(parts[2:], " ")
			if err := c.SendData(parts[1], []byte(message)); err != nil {
				fmt.Printf("Error sending data: %v\n", err)
			}

		case "help":
			fmt.Println("\nCommands:")
			fmt.Println("  list                    - List known peers")
			fmt.Println("  connections             - Show direct P2P connections")
			fmt.Println("  connect <peer_id>       - Connect to peer via UDP hole punching")
			fmt.Println("  send <peer_id> <msg>    - Send message to peer (direct if possible)")
			fmt.Println("  help                    - Show this help")
			fmt.Println("  quit                    - Exit")

		case "quit":
			return

		default:
			fmt.Println("Unknown command. Type 'help' for available commands.")
		}
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage:")
		fmt.Println("  Server mode: go run main.go server <port>")
		fmt.Println("  Client mode: go run main.go client <id> <server_addr>")
		return
	}

	switch os.Args[1] {
	case "server":
		port := "8080"
		if len(os.Args) > 2 {
			port = os.Args[2]
		}

		server, err := NewServer(":" + port)
		if err != nil {
			log.Fatalf("Failed to create server: %v", err)
		}

		if err := server.Start(); err != nil {
			log.Fatalf("Server error: %v", err)
		}

	case "client":
		if len(os.Args) < 4 {
			fmt.Println("Usage: go run main.go client <id> <server_addr>")
			return
		}

		clientID := os.Args[2]
		serverAddr := os.Args[3]

		client, err := NewClient(clientID, serverAddr)
		if err != nil {
			log.Fatalf("Failed to create client: %v", err)
		}

		if err := client.Start(); err != nil {
			log.Fatalf("Client start error: %v", err)
		}

		fmt.Printf("Client %s started. Local address: %s\n", clientID, client.localAddr)
		fmt.Println("Type 'help' for available commands.")

		time.Sleep(1 * time.Second)
		client.RunCLI()

	default:
		fmt.Println("Unknown mode. Use 'server' or 'client'.")
	}
}
