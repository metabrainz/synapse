package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"

	"github.com/metabrainz/synapse/internal/adapter"
	"github.com/metabrainz/synapse/internal/api"
	"github.com/metabrainz/synapse/internal/eventtype"
)

func main() {
	out := flag.String("out", "", "directory to write the spec and each tenant's event schemas to")
	flag.Parse()
	if *out == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*out); err != nil {
		fmt.Fprintln(os.Stderr, "openapi:", err)
		os.Exit(1)
	}
}

func run(out string) error {
	reg := eventtype.NewRegistry(eventtype.KnownTenants)
	err := adapter.Build(context.Background(), adapter.Options{
		MailService: adapter.MailServiceOptions{URL: "http://localhost"},
		Telegram:    adapter.TelegramOptions{BotToken: "offline"},
		Registry:    reg,
	})
	if err != nil {
		return err
	}

	rec := httptest.NewRecorder()
	api.NewRouter(api.Config{}, api.Deps{Registry: reg}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		return fmt.Errorf("GET /openapi.json: status %d", rec.Code)
	}
	if err := write(filepath.Join(out, "openapi.json"), rec.Body.Bytes()); err != nil {
		return err
	}

	for _, t := range eventtype.KnownTenants {
		b, err := tenantSpec(rec.Body.Bytes(), t.ID)
		if err != nil {
			return err
		}
		if err := write(filepath.Join(out, t.ID, "openapi.json"), b); err != nil {
			return err
		}
	}
	return nil
}

func tenantSpec(spec []byte, tenant string) ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(spec, &doc); err != nil {
		return nil, err
	}
	components, _ := doc["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	kept := map[string]any{}
	for name, schema := range schemas {
		if strings.HasPrefix(name, tenant+".") {
			kept[name] = schema
		}
	}
	doc["components"] = map[string]any{"schemas": kept}
	return json.MarshalIndent(doc, "", "  ")
}

func write(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
