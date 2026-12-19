package sockudo

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// HTTPObject is a channel's LiveObjects handle.
type HTTPObject struct {
	client  *Client
	channel string
}

// Object selects the channel for signed LiveObjects requests.
func (c *Client) Object(channel string) HTTPObject { return HTTPObject{c, channel} }

// ObjectGetParams selects a nested path or starts from a known object ID.
// Compact defaults to true. Use false for the full typed JSON graph.
type ObjectGetParams struct {
	ObjectID string
	Path     string
	Compact  *bool
}

// ObjectPublishResult acknowledges a committed operation or batch.
type ObjectPublishResult struct {
	Channel   string   `json:"channel"`
	MessageID string   `json:"messageId"`
	ObjectIDs []string `json:"objectIds"`
}

var validObjectID = regexp.MustCompile(`^[a-zA-Z0-9_:@-]+$`)

func (o HTTPObject) request(method, id string, params map[string]string, body []byte) ([]byte, error) {
	c := o.client
	if !validChannel(o.channel) {
		return nil, errors.New("invalid channel name")
	}
	path := fmt.Sprintf("/apps/%s/channels/%s/object", c.AppID, o.channel)
	if id != "" {
		if !validObjectID.MatchString(id) {
			return nil, errors.New("invalid object ID")
		}
		path += "/" + id
	}
	u, err := createRequestURL(method, c.Host, path, c.Key, c.Secret, authTimestamp(), c.Secure, body, params, c.Cluster)
	if err != nil {
		return nil, err
	}
	return c.request(method, u, body)
}

// Get returns the compact JSON value or full typed graph.
func (o HTTPObject) Get(params ObjectGetParams) (json.RawMessage, error) {
	query := map[string]string{}
	if params.Path != "" {
		query["path"] = params.Path
	}
	if params.Compact != nil {
		query["compact"] = strconv.FormatBool(*params.Compact)
	}
	return o.request("GET", params.ObjectID, query, nil)
}

// Publish takes one operation or a slice of operations in LiveObjects JSON wire format.
func (o HTTPObject) Publish(operations any) (*ObjectPublishResult, error) {
	body, err := json.Marshal(operations)
	if err != nil {
		return nil, err
	}
	data, err := o.request("POST", "", nil, body)
	if err != nil {
		return nil, err
	}
	var result ObjectPublishResult
	if err = json.Unmarshal(data, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// GeneratedObjectID pairs an object ID with the initial value and nonce used to compute it.
type GeneratedObjectID struct {
	ObjectID     string `json:"objectId"`
	InitialValue string `json:"initialValue"`
	Nonce        string `json:"nonce"`
}

// GenerateObjectID prepares a mapCreateWithObjectId or counterCreateWithObjectId operation.
func (o HTTPObject) GenerateObjectID(create map[string]any) (*GeneratedObjectID, error) {
	_, hasMap := create["mapCreate"]
	_, hasCounter := create["counterCreate"]
	if hasMap == hasCounter {
		return nil, errors.New("expected mapCreate or counterCreate")
	}
	kind := "map"
	if hasCounter {
		kind = "counter"
	}
	data, err := json.Marshal(create[kind+"Create"])
	if err != nil {
		return nil, err
	}
	if data[0] != '{' {
		return nil, errors.New("expected an object as the initial value")
	}
	var entropy [12]byte
	if _, err = rand.Read(entropy[:]); err != nil {
		return nil, err
	}
	nonce := base64.RawURLEncoding.EncodeToString(entropy[:])
	digest := sha256.Sum256([]byte(string(data) + ":" + nonce))
	id := fmt.Sprintf("%s:%s@%d", kind, base64.RawURLEncoding.EncodeToString(digest[:]), time.Now().UnixMilli())
	return &GeneratedObjectID{id, string(data), nonce}, nil
}
