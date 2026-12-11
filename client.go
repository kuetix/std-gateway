// Package gateway holds the protocol adapters (STOMP, AMQP 1.0) that sit in
// front of the broker. An adapter owns only framing and session state; every
// broker decision - authentication, ACLs, routing, persistence, redelivery -
// is made by the WSL workflows, reached through the same REST API a browser
// uses. That is ActiveMQ's TransportConnector/ProtocolConverter split.
package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Message is a delivered message in protocol-neutral form.
type Message struct {
	ID            string                 `json:"id"`
	Destination   Destination            `json:"destination"`
	Body          interface{}            `json:"body"`
	Properties    map[string]interface{} `json:"properties"`
	Priority      interface{}            `json:"priority"`
	Persistent    *bool                  `json:"persistent"`
	Timestamp     int64                  `json:"timestamp"`
	Producer      string                 `json:"producer"`
	CorrelationID string                 `json:"correlationId"`
	ReplyTo       string                 `json:"replyTo"`
	DeliveryCount int                    `json:"deliveryCount"`
	Redelivered   bool                   `json:"redelivered"`
}

type Destination struct {
	Kind string `json:"kind"` // "queue" | "topic"
	Name string `json:"name"`
}

// SendOpts are the producer-side fields of a message.
type SendOpts struct {
	Body          interface{}
	Properties    map[string]interface{}
	Persistent    bool
	Priority      int
	TTLMs         int64
	CorrelationID string
	ReplyTo       string
	TransactionID string
}

type SubOpts struct {
	Durable          bool
	SubscriptionName string
	Prefetch         int
}

// Error carries the broker's HTTP status so adapters can map it to a protocol error.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("broker %d: %s", e.Status, e.Message) }

// Client talks to the broker's REST API. One Client is shared by all sessions;
// the per-connection token is passed in each call.
type Client struct {
	Base   string
	HTTP   *http.Client
	Secret string // proves to Stamp that this is a protocol adapter
}

func NewClient(base string) *Client {
	return &Client{Base: base, HTTP: &http.Client{Timeout: 20 * time.Second}}
}

func (c *Client) do(method, path, token string, in interface{}) (map[string]interface{}, error) {
	return c.doAs(method, path, token, in, nil)
}

func (c *Client) doAs(method, path, token string, in interface{}, peer *Peer) (map[string]interface{}, error) {
	var rd io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.Base+path, rd)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if peer != nil && c.Secret != "" {
		req.Header.Set("X-Kqm-Adapter", c.Secret)
		req.Header.Set("X-Kqm-Remote", peer.Remote)
		req.Header.Set("X-Kqm-Protocol", peer.Protocol)
		req.Header.Set("X-Kqm-Agent", peer.Agent)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var env struct {
		Data  map[string]interface{} `json:"data"`
		Error interface{}            `json:"error"`
	}
	_ = json.Unmarshal(raw, &env)
	if resp.StatusCode >= 400 {
		msg := string(raw)
		if m, ok := env.Data["error"].(string); ok {
			msg = m
		} else if m, ok := env.Error.(string); ok {
			msg = m
		}
		return nil, &Error{Status: resp.StatusCode, Message: msg}
	}
	if env.Data == nil {
		env.Data = map[string]interface{}{}
	}
	return env.Data, nil
}

func str(m map[string]interface{}, k string) string { s, _ := m[k].(string); return s }

// Open authenticates and opens a broker connection (ConnectionInfo).
func (c *Client) Open(clientID, user, pass string, peer Peer) (connID, token string, err error) {
	d, err := c.doAs("POST", "/api/connections", "", map[string]string{"clientId": clientID, "username": user, "password": pass}, &peer)
	if err != nil {
		return "", "", err
	}
	return str(d, "connectionId"), str(d, "token"), nil
}

func (c *Client) Close(connID, token string) error {
	_, err := c.do("DELETE", "/api/connections/"+url.PathEscape(connID), token, nil)
	return err
}

func (c *Client) Send(token string, dest Destination, o SendOpts) (string, error) {
	body := map[string]interface{}{"body": o.Body, "persistent": o.Persistent}
	if len(o.Properties) > 0 {
		body["properties"] = o.Properties
	}
	if o.Priority != 0 {
		body["priority"] = o.Priority
	}
	if o.TTLMs > 0 {
		body["ttlMs"] = o.TTLMs
	}
	if o.CorrelationID != "" {
		body["correlationId"] = o.CorrelationID
	}
	if o.ReplyTo != "" {
		body["replyTo"] = o.ReplyTo
	}
	if o.TransactionID != "" {
		body["transactionId"] = o.TransactionID
	}
	d, err := c.do("POST", destPath(dest)+"/messages", token, body)
	if err != nil {
		return "", err
	}
	return str(d, "messageId"), nil
}

func (c *Client) Subscribe(token string, dest Destination, o SubOpts) (string, error) {
	body := map[string]interface{}{}
	if o.Durable {
		body["durable"] = true
		body["subscriptionName"] = o.SubscriptionName
	}
	if o.Prefetch > 0 {
		body["prefetch"] = o.Prefetch
	}
	d, err := c.do("POST", destPath(dest)+"/subscriptions", token, body)
	if err != nil {
		return "", err
	}
	return str(d, "subscriptionId"), nil
}

func (c *Client) Unsubscribe(token, subID string) error {
	_, err := c.do("DELETE", "/api/subscriptions/"+url.PathEscape(subID), token, nil)
	return err
}

// Receive pulls up to max messages (the broker enforces the prefetch window).
func (c *Client) Receive(token, subID string, max int) ([]Message, error) {
	d, err := c.do("GET", fmt.Sprintf("/api/subscriptions/%s/messages?max=%d", url.PathEscape(subID), max), token, nil)
	if err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(d["messages"])
	var out []Message
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// Ack settles messages. typ is "ack", "nack" or "poison".
func (c *Client) Ack(token, subID string, ids []string, typ string) error {
	_, err := c.do("POST", "/api/subscriptions/"+url.PathEscape(subID)+"/acks", token, map[string]interface{}{"messageIds": ids, "type": typ})
	return err
}

func (c *Client) TxBegin(token string) (string, error) {
	d, err := c.do("POST", "/api/transactions", token, map[string]interface{}{})
	if err != nil {
		return "", err
	}
	return str(d, "transactionId"), nil
}

func (c *Client) TxEnd(token, txID string, commit bool) error {
	verb := "rollback"
	if commit {
		verb = "commit"
	}
	_, err := c.do("POST", "/api/transactions/"+url.PathEscape(txID)+"/"+verb, token, map[string]interface{}{})
	return err
}

func destPath(d Destination) string {
	return "/api/destinations/" + d.Kind + "s/" + d.Name
}

// IsAuth reports whether err is a 401/403 from the broker.
func IsAuth(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Status == 401 || e.Status == 403)
}

// KeepAlive refreshes the connection record's TTL (KeepAliveInfo).
func (c *Client) KeepAlive(connID, token string) error {
	_, err := c.do("POST", "/api/connections/"+url.PathEscape(connID)+"/keepalive", token, map[string]interface{}{})
	return err
}
