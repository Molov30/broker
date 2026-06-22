package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestHandler_TestTaskCase(t *testing.T) {
	h := InitHandler()

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	client := srv.Client()

	do(t, client, http.MethodPut, srv.URL+"/pet?v=cat", nil, "", http.StatusOK)

	do(t, client, http.MethodPut, srv.URL+"/pet?v=dog", nil, "", http.StatusOK)

	do(t, client, http.MethodPut, srv.URL+"/role?v=manager", nil, "", http.StatusOK)

	do(t, client, http.MethodPut, srv.URL+"/role?v=executive", nil, "", http.StatusOK)

	do(t, client, http.MethodPut, srv.URL+"/role", nil, "", http.StatusBadRequest)

	do(t, client, http.MethodGet, srv.URL+"/pet", nil, "cat", http.StatusOK)

	do(t, client, http.MethodGet, srv.URL+"/pet", nil, "dog", http.StatusOK)

	do(t, client, http.MethodGet, srv.URL+"/role", nil, "manager", http.StatusOK)

	do(t, client, http.MethodGet, srv.URL+"/role", nil, "executive", http.StatusOK)

	do(t, client, http.MethodGet, srv.URL+"/role", nil, "", http.StatusNotFound)

}

func TestHandler_WithTimeout(t *testing.T) {
	// t.Skip("Для таких сценариев лучше использовать synctest")

	h := InitHandler()

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	client := srv.Client()

	t.Run("timeout exceeded", func(t *testing.T) {
		do(t, client, http.MethodGet, srv.URL+"/role?timeout=1", nil, "", http.StatusNotFound)
	})

	t.Run("message not lost after waiter timeout", func(t *testing.T) {
		do(t, client, http.MethodGet, srv.URL+"/lost?timeout=1", nil, "", http.StatusNotFound)
		do(t, client, http.MethodPut, srv.URL+"/lost?v=hello", nil, "", http.StatusOK)
		do(t, client, http.MethodGet, srv.URL+"/lost", nil, "hello", http.StatusOK)
	})

	t.Run("wait value", func(t *testing.T) {
		wg := sync.WaitGroup{}

		wg.Go(func() {
			do(t, client, http.MethodGet, srv.URL+"/pet?timeout=5", nil, "manager", http.StatusOK)
		})

		wg.Go(func() {
			time.Sleep(2 * time.Second)
			do(t, client, http.MethodPut, srv.URL+"/pet?v=manager", nil, "", http.StatusOK)
		})

		wg.Wait()
	})

	t.Run("waiter fifo", func(t *testing.T) {
		get := func() (string, int) {
			req, _ := http.NewRequest(http.MethodGet, srv.URL+"/fifo?timeout=5", nil)
			resp, _ := client.Do(req)
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			return string(body), resp.StatusCode
		}

		type result struct {
			body   string
			status int
		}

		ch1 := make(chan result, 1)
		ch2 := make(chan result, 1)

		go func() { b, s := get(); ch1 <- result{b, s} }()
		time.Sleep(50 * time.Millisecond)
		go func() { b, s := get(); ch2 <- result{b, s} }()
		time.Sleep(50 * time.Millisecond)

		do(t, client, http.MethodPut, srv.URL+"/fifo?v=first", nil, "", http.StatusOK)
		do(t, client, http.MethodPut, srv.URL+"/fifo?v=second", nil, "", http.StatusOK)

		r1, r2 := <-ch1, <-ch2
		Equal(t, "first", r1.body)
		Equal(t, http.StatusOK, r1.status)
		Equal(t, "second", r2.body)
		Equal(t, http.StatusOK, r2.status)
	})

}

func do(t *testing.T, client *http.Client, method, url string, body io.Reader, expectedContent string, expectedStatus int) {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	NoError(t, err)

	resp, err := client.Do(req)
	NoError(t, err)
	Equal(t, expectedStatus, resp.StatusCode)

	respContent, err := io.ReadAll(resp.Body)
	NoError(t, err)
	Equal(t, expectedContent, string(respContent))
	resp.Body.Close()

}

func NoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Logf("unexpected error: %s", err.Error())
		t.FailNow()
	}
}

func Equal[T comparable](t *testing.T, expected, actual T) {
	t.Helper()
	if expected != actual {
		t.Logf("expected '%v', got '%v'", expected, actual)
		t.FailNow()
	}
}
