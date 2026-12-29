package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/1337kid/MajorProject/internal/protocol"
)

const responseLimit = 1 << 20

func main() {
	serverURL := flag.String("server", "http://127.0.0.1:8080", "HTTP/JSON server URL")
	flag.Parse()
	if err := run(*serverURL, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
}

func run(serverURL string, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: client [--server URL] put KEY VALUE | get KEY | delete KEY | status")
	}
	base, err := url.Parse(strings.TrimRight(serverURL, "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		return fmt.Errorf("invalid server URL %q", serverURL)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	httpClient := &http.Client{Timeout: 10 * time.Second}
	switch args[0] {
	case "put":
		if len(args) != 3 {
			return errors.New("usage: client put KEY VALUE")
		}
		clientID, err := newClientID()
		if err != nil {
			return err
		}
		body, err := json.Marshal(protocol.PutRequest{
			Value:       []byte(args[2]),
			ClientID:    clientID,
			SequenceNum: 1,
		})
		if err != nil {
			return err
		}
		response, err := doRequest(ctx, httpClient, http.MethodPut, kvURL(base, args[1]), body)
		if err != nil {
			return err
		}
		var result protocol.MutationResponse
		if err := decodeResponse(response, &result); err != nil {
			return err
		}
		fmt.Printf("PUT committed at index %d\n", result.AppliedIndex)
		return nil
	case "get":
		if len(args) != 2 {
			return errors.New("usage: client get KEY")
		}
		response, err := doRequest(ctx, httpClient, http.MethodGet, kvURL(base, args[1]), nil)
		if err != nil {
			return err
		}
		var result protocol.KVResponse
		if err := decodeResponse(response, &result); err != nil {
			return err
		}
		if !result.Found {
			fmt.Println("key not found")
			return nil
		}
		fmt.Printf("%s\n", result.Value)
		return nil
	case "delete":
		if len(args) != 2 {
			return errors.New("usage: client delete KEY")
		}
		clientID, err := newClientID()
		if err != nil {
			return err
		}
		body, err := json.Marshal(protocol.DeleteRequest{ClientID: clientID, SequenceNum: 1})
		if err != nil {
			return err
		}
		response, err := doRequest(ctx, httpClient, http.MethodDelete, kvURL(base, args[1]), body)
		if err != nil {
			return err
		}
		var result protocol.MutationResponse
		if err := decodeResponse(response, &result); err != nil {
			return err
		}
		fmt.Printf("DELETE committed at index %d\n", result.AppliedIndex)
		return nil
	case "status":
		if len(args) != 1 {
			return errors.New("usage: client status")
		}
		statusURL := *base
		statusURL.Path = strings.TrimRight(statusURL.Path, "/") + protocol.StatusPath
		response, err := doRequest(ctx, httpClient, http.MethodGet, &statusURL, nil)
		if err != nil {
			return err
		}
		var result protocol.StatusResponse
		if err := decodeResponse(response, &result); err != nil {
			return err
		}
		fmt.Printf("node=%d role=%s raft=%s term=%d leader=%d commit=%d processed=%d applied=%d\n",
			result.NodeID, result.Role, result.RaftState, result.Term, result.LeaderID,
			result.CommitIndex, result.RaftProcessedIndex, result.StateAppliedIndex)
		return nil
	default:
		return fmt.Errorf("unknown command %q; expected put, get, delete, or status", args[0])
	}
}

func kvURL(base *url.URL, key string) *url.URL {
	result := *base
	result.Path = strings.TrimRight(result.Path, "/") + protocol.KVPathPrefix + key
	result.RawPath = strings.TrimRight(base.EscapedPath(), "/") +
		protocol.KVPathPrefix + url.PathEscape(key)
	return &result
}

func doRequest(ctx context.Context, client *http.Client, method string, endpoint *url.URL, body []byte) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return response, nil
	}
	defer response.Body.Close()
	var failure protocol.ErrorResponse
	if err := json.NewDecoder(io.LimitReader(response.Body, responseLimit)).Decode(&failure); err != nil {
		return nil, fmt.Errorf("server returned HTTP %s", response.Status)
	}
	if failure.LeaderID != 0 {
		return nil, fmt.Errorf("server returned HTTP %s: %s (current leader node %d)", response.Status, failure.Error, failure.LeaderID)
	}
	return nil, fmt.Errorf("server returned HTTP %s: %s", response.Status, failure.Error)
}

func decodeResponse(response *http.Response, destination any) error {
	defer response.Body.Close()
	if err := json.NewDecoder(io.LimitReader(response.Body, responseLimit)).Decode(destination); err != nil {
		return fmt.Errorf("decode server response: %w", err)
	}
	return nil
}

func newClientID() (uint64, error) {
	var bytes [8]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return 0, fmt.Errorf("generate client ID: %w", err)
	}
	id := binary.BigEndian.Uint64(bytes[:])
	if id == 0 {
		id = 1
	}
	return id, nil
}
