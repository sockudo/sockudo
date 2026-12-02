package sockudo

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"gopkg.in/stretchr/testify.v1/assert"
)

func TestTerminateUserConnectionsInvalidUserId(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		t.Fatal("No request should reach the API")
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	err := client.TerminateUserConnections("")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "User id '' is invalid")
}

func TestTerminateUserConnectionsSuccessCase(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		res.WriteHeader(200)
		fmt.Fprintf(res, "{}")
		assert.Equal(t, "POST", req.Method)
		assert.True(t, strings.Contains(req.URL.Path, "/users/user-123/terminate_connections"))
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	err := client.TerminateUserConnections("user-123")
	assert.NoError(t, err)
}

func TestForceReconnectUserInvalidUserId(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		t.Fatal("No request should reach the API")
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	err := client.ForceReconnectUser("")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "User id '' is invalid")
}

func TestForceReconnectUserSuccessCase(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		res.WriteHeader(200)
		fmt.Fprintf(res, "{}")
		assert.Equal(t, "POST", req.Method)
		assert.True(t, strings.Contains(req.URL.Path, "/users/user-123/force_reconnect"))
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	err := client.ForceReconnectUser("user-123")
	assert.NoError(t, err)
}

func TestTerminateChannelConnectionsInvalidChannel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		t.Fatal("No request should reach the API")
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	_, err := client.TerminateChannelConnections("bad channel")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "Channel name 'bad channel' is invalid")
}

func TestTerminateChannelConnectionsSuccessCase(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		assert.Equal(t, "POST", req.Method)
		assert.Equal(t, "/apps/id/channels/private-room/terminate_connections", req.URL.Path)
		assert.Equal(t, "{}", string(body))
		res.WriteHeader(200)
		fmt.Fprintf(res, `{"ok":true,"closed_connections":3}`)
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	result, err := client.TerminateChannelConnections("private-room")
	assert.NoError(t, err)
	assert.Equal(t, &TerminateChannelConnectionsResponse{Ok: true, ClosedConnections: 3}, result)
}

func TestConnectionCountSuccessCase(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		assert.Equal(t, "GET", req.Method)
		assert.Equal(t, "/apps/id/connections", req.URL.Path)
		res.WriteHeader(200)
		fmt.Fprintf(res, `{"connections":42}`)
	}))
	defer server.Close()

	u, _ := url.Parse(server.URL)
	client := Client{AppID: "id", Key: "key", Secret: "secret", Host: u.Host}
	count, err := client.ConnectionCount()
	assert.NoError(t, err)
	assert.Equal(t, &ConnectionCountResponse{Connections: 42}, count)
}
