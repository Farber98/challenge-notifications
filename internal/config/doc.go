// Package config reads the environment and hands the service a typed
// configuration.
//
// It is the only package that reads environment variables. Everything else
// takes its settings as arguments, so tests run without a live environment.
package config
