package http

import (
	"github.com/jt0/gomer/gomerr"
)

type UnknownHostError struct {
	gomerr.Gomerr
	Host string
}

func UnknownHost(host string) *UnknownHostError {
	return gomerr.BuildWithoutStack(new(UnknownHostError), host).(*UnknownHostError)
}

type UnroutableError struct {
	gomerr.Gomerr
	Route string
}

func Unroutable() *UnroutableError {
	return gomerr.BuildWithoutStack(new(UnroutableError)).(*UnroutableError)
}
