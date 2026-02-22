package connpool

import (
	"container/list"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"
)

// --- Core Data Structures ---

type ConnState int

const (
	Idle  ConnState = iota // 0 — in the idle list, available for borrowing
	InUse                  // 1 — checked out by a caller
)

type Connection struct {
	ID        string     // unique string ID (nano timestamp); used as map key everywhere
	RawConn   *sql.DB    // the actual DB handle; this is what runs queries
	State     ConnState  // Idle or InUse; lets us sanity-check transitions
	CreatedAt time.Time  // birth time (needed for maxLifetime in production)
	LastUsed  time.Time  // stamped on every borrow/return; idle evictor checks this
}

type ConnectionPool struct {
	mu sync.Mutex // single mutex protects ALL mutable state

	// --- Config (immutable after creation) ---
	minConns        int
	maxConns        int
	idleTimeout     time.Duration
	scaleUpThresh   float64
	scaleDownThresh float64
	dsn             string

	// --- Runtime state ---
	connections map[string]*Connection    // master registry of every connection
	idleList    *list.List                // front = LRU, back = MRU
	idleMap     map[string]*list.Element  // connID → list element for O(1) remove/promote
	affinityMap map[string]string         // requestID → connID for connection stickiness
	totalConns  int
	activeConns int
	stopChan    chan struct{}
}

// --- Pool Initialization ---

func NewConnectionPool(minConns, maxConns int, idleTimeout time.Duration,
	scaleUpThresh, scaleDownThresh float64, dsn string) (*ConnectionPool, error) {

	pool := &ConnectionPool{
		minConns:        minConns,
		maxConns:        maxConns,
		idleTimeout:     idleTimeout,
		scaleUpThresh:   scaleUpThresh,
		scaleDownThresh: scaleDownThresh,
		dsn:             dsn,
		connections:     make(map[string]*Connection),
		idleList:        list.New(),
		idleMap:         make(map[string]*list.Element),
		affinityMap:     make(map[string]string),
		stopChan:        make(chan struct{}),
	}

	// Pre-warm: fail loudly if we can't even create the minimum
	for i := 0; i < minConns; i++ {
		conn, err := pool.createConnection()
		if err != nil {
			return nil, fmt.Errorf("failed to initialize pool: %w", err)
		}
		pool.connections[conn.ID] = conn
		pool.addToIdleList(conn)
		pool.totalConns++
	}

	go pool.dynamicScaler() // auto-scales pool size every 5s
	go pool.idleEvictor()   // evicts stale idle connections every 10s

	return pool, nil
}

func (p *ConnectionPool) createConnection() (*Connection, error) {
	rawConn, err := sql.Open("postgres", p.dsn)
	if err != nil {
		return nil, err
	}

	return &Connection{
		ID:        fmt.Sprintf("conn-%d", time.Now().UnixNano()),
		RawConn:   rawConn,
		State:     Idle,
		CreatedAt: time.Now(),
		LastUsed:  time.Now(),
	}, nil
}

// --- LRU Idle List Management ---

func (p *ConnectionPool) addToIdleList(conn *Connection) {
	elem := p.idleList.PushBack(conn)
	p.idleMap[conn.ID] = elem
}

func (p *ConnectionPool) removeFromIdleList(connID string) {
	if elem, ok := p.idleMap[connID]; ok {
		p.idleList.Remove(elem)
		delete(p.idleMap, connID)
	}
}

func (p *ConnectionPool) promoteInIdleList(connID string) {
	if elem, ok := p.idleMap[connID]; ok {
		p.idleList.MoveToBack(elem)
	}
}

func (p *ConnectionPool) evictLRU() {
	front := p.idleList.Front()
	if front == nil {
		return
	}

	conn := front.Value.(*Connection)
	p.idleList.Remove(front)
	delete(p.idleMap, conn.ID)
	delete(p.connections, conn.ID)
	delete(p.affinityMap, conn.ID)

	conn.RawConn.Close()
	p.totalConns--
}

// --- Borrow Connection (with Connection Affinity) ---

func (p *ConnectionPool) BorrowConnection(requestID string) (*Connection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Step 1: Affinity — reuse same connection this requestID used before
	if connID, ok := p.affinityMap[requestID]; ok {
		if conn, exists := p.connections[connID]; exists && conn.State == Idle {
			conn.State = InUse
			conn.LastUsed = time.Now()
			p.removeFromIdleList(conn.ID)
			p.activeConns++
			return conn, nil
		}
	}

	// Step 2: Pick MOST recently used idle connection (back of LRU)
	if p.idleList.Len() > 0 {
		back := p.idleList.Back()
		conn := back.Value.(*Connection)
		conn.State = InUse
		conn.LastUsed = time.Now()
		p.removeFromIdleList(conn.ID)
		p.activeConns++
		p.affinityMap[requestID] = conn.ID
		return conn, nil
	}

	// Step 3: Grow — create new connection if under ceiling
	if p.totalConns < p.maxConns {
		conn, err := p.createConnection()
		if err != nil {
			return nil, err
		}
		conn.State = InUse
		p.connections[conn.ID] = conn
		p.totalConns++
		p.activeConns++
		p.affinityMap[requestID] = conn.ID
		return conn, nil
	}

	// Step 4: Pool exhausted
	return nil, errors.New("connection pool exhausted, try again later")
}

// --- Return Connection ---

func (p *ConnectionPool) ReturnConnection(conn *Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()

	conn.State = Idle
	conn.LastUsed = time.Now()
	p.activeConns--

	p.addToIdleList(conn) // push to BACK = most recently used position
}

// --- Execute Query ---

type QueryResult struct {
	Rows []map[string]interface{}
	Err  error
}

func (p *ConnectionPool) ExecuteQuery(requestID string, query string, args ...interface{}) *QueryResult {
	conn, err := p.BorrowConnection(requestID)
	if err != nil {
		return &QueryResult{Err: err}
	}
	defer p.ReturnConnection(conn) // ALWAYS return — even on error or panic

	rows, err := conn.RawConn.Query(query, args...)
	if err != nil {
		return &QueryResult{Err: err}
	}
	defer rows.Close()

	var result []map[string]interface{}
	cols, _ := rows.Columns()

	for rows.Next() {
		row := make(map[string]interface{})
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		rows.Scan(ptrs...)
		for i, col := range cols {
			row[col] = vals[i]
		}
		result = append(result, row)
	}

	return &QueryResult{Rows: result}
}

// --- Dynamic Scaling (Background Worker) ---

func (p *ConnectionPool) dynamicScaler() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			p.mu.Lock()
			if p.totalConns == 0 {
				p.mu.Unlock()
				continue
			}
			usage := float64(p.activeConns) / float64(p.totalConns)

			// Scale UP: proactively add idle connections (max 2 per tick)
			if usage >= p.scaleUpThresh && p.totalConns < p.maxConns {
				toAdd := min((p.maxConns - p.totalConns), 2)
				for i := 0; i < toAdd; i++ {
					conn, err := p.createConnection()
					if err == nil {
						p.connections[conn.ID] = conn
						p.addToIdleList(conn)
						p.totalConns++
					}
				}
			}

			// Scale DOWN: shrink pool to free DB slots (never below minConns)
			if usage <= p.scaleDownThresh && p.totalConns > p.minConns {
				toRemove := min((p.totalConns - p.minConns), 2)
				for i := 0; i < toRemove; i++ {
					if p.totalConns <= p.minConns {
						break
					}
					p.evictLRU()
				}
			}

			p.mu.Unlock()
		case <-p.stopChan:
			return
		}
	}
}

// --- Idle Connection Evictor (LRU + TTL) ---

func (p *ConnectionPool) idleEvictor() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			p.mu.Lock()
			now := time.Now()

			for elem := p.idleList.Front(); elem != nil; {
				conn := elem.Value.(*Connection)
				next := elem.Next() // grab next BEFORE removing current

				if now.Sub(conn.LastUsed) > p.idleTimeout {
					if p.totalConns > p.minConns {
						p.idleList.Remove(elem)
						delete(p.idleMap, conn.ID)
						delete(p.connections, conn.ID)
						conn.RawConn.Close()
						p.totalConns--
					}
				} else {
					break // EARLY EXIT: list is sorted, nothing after is older
				}
				elem = next
			}

			p.mu.Unlock()
		case <-p.stopChan:
			return
		}
	}
}

// --- Graceful Shutdown ---

func (p *ConnectionPool) Shutdown() {
	close(p.stopChan)

	p.mu.Lock()
	defer p.mu.Unlock()

	for _, conn := range p.connections {
		conn.RawConn.Close()
	}

	p.connections = nil
	p.idleList.Init()
	p.idleMap = nil
	p.affinityMap = nil
	p.totalConns = 0
	p.activeConns = 0
}

// --- Stats (Monitoring) ---

func (p *ConnectionPool) Stats() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return map[string]int{
		"total":  p.totalConns,
		"active": p.activeConns,
		"idle":   p.idleList.Len(),
	}
}