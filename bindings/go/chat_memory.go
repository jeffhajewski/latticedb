package latticedb

import (
	"errors"
	"strings"
	"time"

	cgobridge "github.com/jeffhajewski/latticedb/bindings/go/internal/cgo"
)

// RunCLI executes the embedded `lattice` CLI with args (excluding argv[0]) and
// returns its exit code (0 on success).
func RunCLI(args ...string) int {
	argv := make([]string, 0, len(args)+1)
	argv = append(argv, "lattice")
	argv = append(argv, args...)
	return cgobridge.RunCLI(argv)
}

// ChatMessage represents a persisted turn inside ChatMemory.
type ChatMessage struct {
	NodeID      NodeID
	SessionID   string
	Role        string
	Content     string
	TurnIndex   int64
	TimestampMS int64
	Metadata    map[string]Value
}

// ChatMemoryOptions configures a graph-backed multi-turn ChatMemory instance.
type ChatMemoryOptions struct {
	SessionID      string
	EntityLabel    string
	DisableIndexes bool
}

// AddMessageOptions supplies optional entities, timestamp, and metadata for a turn.
type AddMessageOptions struct {
	Entities    []string
	TimestampMS *int64
	Metadata    map[string]Value
}

// ChatMemory persists multi-turn agent conversations (:ChatSession -[:HAS_MESSAGE]-> :ChatMessage -[:NEXT_MESSAGE]-> :ChatMessage)
// with 4-tier entity resolution (:MENTIONS), Personalized PageRank GraphRAG Recall(), and Temporal Cypher AS OF queries.
type ChatMemory struct {
	db          *DB
	sessionID   string
	entityLabel string
}

func NewChatMemory(db *DB, opts ...ChatMemoryOptions) (*ChatMemory, error) {
	if db == nil || !db.IsOpen() {
		return nil, ErrDatabaseClosed
	}
	var opt ChatMemoryOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	sid := opt.SessionID
	if sid == "" {
		sid = "default"
	}
	entLabel := opt.EntityLabel
	if entLabel == "" {
		entLabel = "Entity"
	}
	if !opt.DisableIndexes {
		_ = db.CreateNodePropertyIndex("ChatSession", "session_id")
		_ = db.CreateNodeFTSIndex("ChatMessage", "content")
		_ = db.CreateNodePropertyIndex(entLabel, "name")
		_ = db.CreateNodeFTSIndex(entLabel, "name")
	}
	return &ChatMemory{
		db:          db,
		sessionID:   sid,
		entityLabel: entLabel,
	}, nil
}

func (cm *ChatMemory) SessionID() string   { return cm.sessionID }
func (cm *ChatMemory) EntityLabel() string { return cm.entityLabel }
func (cm *ChatMemory) DB() *DB             { return cm.db }

func (cm *ChatMemory) AddMessage(role, content string, opts ...AddMessageOptions) (ChatMessage, error) {
	if cm == nil || cm.db == nil {
		return ChatMessage{}, errors.New("latticedb: ChatMemory is nil")
	}
	var opt AddMessageOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	nowMS := time.Now().UnixMilli()
	if opt.TimestampMS != nil {
		nowMS = *opt.TimestampMS
	}

	sessionRes, err := cm.db.Query(
		"MERGE (s:ChatSession {session_id: $sid}) ON CREATE SET s.valid_from = $ts RETURN id(s) AS id",
		map[string]Value{"sid": cm.sessionID, "ts": nowMS},
	)
	if err != nil {
		return ChatMessage{}, err
	}
	var sessionNodeID NodeID
	if len(sessionRes.Rows) > 0 {
		if idVal, ok := sessionRes.Rows[0]["id"].(int64); ok {
			sessionNodeID = NodeID(idVal)
		}
	}

	tailRes, err := cm.db.Query(
		"MATCH (s:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) "+
			"RETURN id(m) AS id, m.turn_index AS idx ORDER BY m.turn_index DESC LIMIT 1",
		map[string]Value{"sid": cm.sessionID},
	)
	if err != nil {
		return ChatMessage{}, err
	}
	var prevMsgID *NodeID
	var nextTurn int64
	if len(tailRes.Rows) > 0 {
		if idVal, ok := tailRes.Rows[0]["id"].(int64); ok {
			nid := NodeID(idVal)
			prevMsgID = &nid
		}
		if idxVal, ok := tailRes.Rows[0]["idx"].(int64); ok {
			nextTurn = idxVal + 1
		}
	}

	props := make(map[string]Value, len(opt.Metadata)+6)
	for k, v := range opt.Metadata {
		props[k] = v
	}
	props["session_id"] = cm.sessionID
	props["role"] = role
	props["content"] = content
	props["turn_index"] = nextTurn
	props["valid_from"] = nowMS
	props["created_at"] = nowMS

	var msgID NodeID
	err = cm.db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{
			Labels:     []string{"ChatMessage"},
			Properties: props,
		})
		if err != nil {
			return err
		}
		msgID = node.ID
		if _, err := tx.CreateEdge(sessionNodeID, node.ID, "HAS_MESSAGE", CreateEdgeOptions{
			Properties: map[string]Value{"valid_from": nowMS},
		}); err != nil {
			return err
		}
		if prevMsgID != nil {
			if _, err := tx.CreateEdge(*prevMsgID, node.ID, "NEXT_MESSAGE", CreateEdgeOptions{
				Properties: map[string]Value{"valid_from": nowMS},
			}); err != nil {
				return err
			}
		}
		for _, ent := range opt.Entities {
			trimmed := strings.TrimSpace(ent)
			if trimmed == "" {
				continue
			}
			resolved, err := tx.ResolveEntity(ResolveEntityOptions{
				Label: cm.entityLabel,
				Name:  trimmed,
			})
			if err != nil {
				return err
			}
			if _, err := tx.CreateEdge(node.ID, resolved.NodeID, "MENTIONS", CreateEdgeOptions{
				Properties: map[string]Value{"valid_from": nowMS},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return ChatMessage{}, err
	}

	return ChatMessage{
		NodeID:      msgID,
		SessionID:   cm.sessionID,
		Role:        role,
		Content:     content,
		TurnIndex:   nextTurn,
		TimestampMS: nowMS,
		Metadata:    opt.Metadata,
	}, nil
}

func (cm *ChatMemory) AddUserMessage(content string, opts ...AddMessageOptions) (ChatMessage, error) {
	return cm.AddMessage("user", content, opts...)
}

func (cm *ChatMemory) AddAssistantMessage(content string, opts ...AddMessageOptions) (ChatMessage, error) {
	return cm.AddMessage("assistant", content, opts...)
}

func (cm *ChatMemory) Messages(limit int) ([]ChatMessage, error) {
	return cm.messagesInternal(limit, nil)
}

func (cm *ChatMemory) MessagesAsOf(asOfMS int64, limit int) ([]ChatMessage, error) {
	return cm.messagesInternal(limit, &asOfMS)
}

func (cm *ChatMemory) messagesInternal(limit int, asOfMS *int64) ([]ChatMessage, error) {
	temporal := ""
	params := map[string]Value{"sid": cm.sessionID}
	if asOfMS != nil {
		temporal = " AS OF $as_of"
		params["as_of"] = *asOfMS
	}
	res, err := cm.db.Query(
		"MATCH (s:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage)"+temporal+" "+
			"RETURN id(m) AS id, m.role AS role, m.content AS content, "+
			"m.turn_index AS idx, m.valid_from AS ts ORDER BY m.turn_index ASC",
		params,
	)
	if err != nil {
		return nil, err
	}
	out := make([]ChatMessage, 0, len(res.Rows))
	for _, r := range res.Rows {
		id, _ := r["id"].(int64)
		role, _ := r["role"].(string)
		content, _ := r["content"].(string)
		idx, _ := r["idx"].(int64)
		ts, _ := r["ts"].(int64)
		out = append(out, ChatMessage{
			NodeID:      NodeID(id),
			SessionID:   cm.sessionID,
			Role:        role,
			Content:     content,
			TurnIndex:   idx,
			TimestampMS: ts,
		})
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

func (cm *ChatMemory) Recall(query string, maxNodes uint32, maxTokens uint32) (ContextResult, error) {
	if maxNodes == 0 {
		maxNodes = 15
	}
	if maxTokens == 0 {
		maxTokens = 1500
	}
	return cm.db.RetrieveContext(ContextOptions{
		Query:       query,
		FTSLabel:    "ChatMessage",
		FTSProperty: "content",
		MaxHops:     2,
		MaxNodes:    maxNodes,
		MaxTokens:   maxTokens,
	})
}

func (cm *ChatMemory) Clear() (int, error) {
	countRes, err := cm.db.Query(
		"MATCH (:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) RETURN count(m) AS c",
		map[string]Value{"sid": cm.sessionID},
	)
	if err != nil {
		return 0, err
	}
	var total int64
	if len(countRes.Rows) > 0 {
		total, _ = countRes.Rows[0]["c"].(int64)
	}
	if total > 0 {
		if _, err := cm.db.Query(
			"MATCH (:ChatSession {session_id: $sid})-[:HAS_MESSAGE]->(m:ChatMessage) DETACH DELETE m",
			map[string]Value{"sid": cm.sessionID},
		); err != nil {
			return 0, err
		}
	}
	return int(total), nil
}
