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
	"sort"
	"strings"

	"github.com/metabrainz/synapse/internal/adapter"
	"github.com/metabrainz/synapse/internal/api"
	"github.com/metabrainz/synapse/internal/eventtype"
	"github.com/metabrainz/synapse/internal/eventtype/eventspec"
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
	// Tenant schemas are nested $defs in the spec; the per-tenant bundles replace them in the TypeScript API types.
	b, err := filterSchemas(rec.Body.Bytes(), func(name string) bool { return !strings.Contains(name, ".") })
	if err != nil {
		return err
	}
	if err := write(filepath.Join(out, "api.json"), b); err != nil {
		return err
	}

	for _, t := range eventtype.KnownTenants {
		b, err = filterSchemas(rec.Body.Bytes(), func(name string) bool { return strings.HasPrefix(name, t.ID+".") })
		if err != nil {
			return err
		}
		if err := write(filepath.Join(out, t.ID, "openapi.json"), b); err != nil {
			return err
		}
		b, err = eventsBundle(t.ID, t.Events)
		if err != nil {
			return err
		}
		if err := write(filepath.Join(out, t.ID, "events.schema.json"), b); err != nil {
			return err
		}
	}
	return nil
}

func filterSchemas(spec []byte, keep func(name string) bool) ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(spec, &doc); err != nil {
		return nil, err
	}
	components, _ := doc["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	kept := map[string]any{}
	for name, schema := range schemas {
		if keep(name) {
			kept[name] = schema
		}
	}
	doc["components"] = map[string]any{"schemas": kept}
	return json.MarshalIndent(doc, "", "  ")
}

// eventsBundle merges a tenant's event schemas into one JSON Schema whose properties map each event name to its
// payload, with the shared $defs hoisted into definitions, so a generator emits plain named types.
func eventsBundle(tenant string, events []eventspec.EventType) ([]byte, error) {
	defs := map[string]any{}
	original := map[string]string{} // hoisted def as the event wrote it, to compare with later events' defs
	props := map[string]any{}
	var names []string
	for _, e := range events {
		var schema map[string]any
		if err := json.Unmarshal(e.Schema(), &schema); err != nil {
			return nil, fmt.Errorf("%s.%s: %w", tenant, e.EventName(), err)
		}
		title, _ := schema["title"].(string)
		local, _ := schema["$defs"].(map[string]any)
		delete(schema, "$defs")
		delete(schema, "$schema")
		rename := map[string]string{}
		fresh := map[string]any{}
		for key, def := range local {
			d, _ := def.(map[string]any)
			name, _ := d["title"].(string)
			if name == "" {
				return nil, fmt.Errorf("%s.%s: $defs/%s has no title", tenant, e.EventName(), key)
			}
			raw, err := json.Marshal(def)
			if err != nil {
				return nil, err
			}
			// A title shared by differently shaped defs is made unique with the event's name.
			if prev, ok := original[name]; ok && prev != string(raw) {
				name = strings.TrimSuffix(title, "Event") + name
			}
			if prev, ok := original[name]; ok && prev != string(raw) {
				return nil, fmt.Errorf("%s.%s: type name %s is taken by a different schema", tenant, e.EventName(), name)
			}
			original[name] = string(raw)
			fresh[name] = def
			rename[key] = name
		}
		relink(schema, rename)
		for name, def := range fresh {
			relink(def, rename)
			if stored, ok := defs[name]; ok {
				// Same def, but it may now point at renamed types that differ from the stored copy's.
				a, _ := json.Marshal(stored)
				b, _ := json.Marshal(def)
				if string(a) != string(b) {
					return nil, fmt.Errorf("%s.%s: type %s refers to different types than an earlier event's copy", tenant, e.EventName(), name)
				}
				continue
			}
			defs[name] = def
		}
		if _, ok := defs[title]; ok {
			return nil, fmt.Errorf("%s.%s: event title %s is also a type name", tenant, e.EventName(), title)
		}
		original[title] = "event:" + title
		defs[title] = schema
		props[e.EventName()] = map[string]any{"$ref": "#/definitions/" + title}
		names = append(names, e.EventName())
	}
	sort.Strings(names)
	root := map[string]any{
		"$schema":              "http://json-schema.org/draft-07/schema#",
		"title":                strings.ToUpper(tenant[:1]) + tenant[1:] + "Events",
		"type":                 "object",
		"properties":           props,
		"required":             names,
		"additionalProperties": false,
		"definitions":          defs,
	}
	return json.MarshalIndent(root, "", "  ")
}

func relink(node any, rename map[string]string) {
	switch n := node.(type) {
	case map[string]any:
		if ref, ok := n["$ref"].(string); ok && strings.HasPrefix(ref, "#/$defs/") {
			n["$ref"] = "#/definitions/" + rename[strings.TrimPrefix(ref, "#/$defs/")]
		}
		for _, v := range n {
			relink(v, rename)
		}
	case []any:
		for _, v := range n {
			relink(v, rename)
		}
	}
}

func write(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
