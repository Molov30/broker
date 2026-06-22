package main

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"
)

type Handler struct {
	broker *Broker
}

func newHandler(broker *Broker) *Handler {
	return &Handler{
		broker: broker,
	}
}

func InitHandler() http.Handler {
	broker := NewBroker()
	handler := newHandler(broker)

	mux := http.NewServeMux()

	mux.HandleFunc(http.MethodPut+" /{topic}", handler.SendMsg)
	mux.HandleFunc(http.MethodGet+" /{topic}", handler.ReadMsg)

	return mux
}

func (h *Handler) SendMsg(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if topic == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	msg := r.URL.Query().Get("v")
	if msg == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	h.broker.SendMsg(topic, msg)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) ReadMsg(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if topic == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 0)
	defer cancel()
	if timeoutParam := r.URL.Query().Get("timeout"); timeoutParam != "" {
		timeout, err := strconv.ParseInt(timeoutParam, 10, 64)
		if nil == err {
			ctx, cancel = context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
			defer cancel()
		}
	}

	msg, err := h.broker.ReadMsg(ctx, topic)
	if err != nil {
		if errors.Is(err, ErrEmpty) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.Write([]byte(msg))
}
