package v1

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestOpenAPIDescribesReadOnlyOperations(t *testing.T) {
	var contract struct {
		Paths map[string]map[string]struct {
			Security  []map[string][]string      `json:"security"`
			Responses map[string]json.RawMessage `json:"responses"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(OpenAPI, &contract); err != nil {
		t.Fatalf("parse OpenAPI: %v", err)
	}
	want := map[string]string{
		"/v1/capabilities":     "get",
		"/v1/openapi.json":     "get",
		"/v1/resources":        "get",
		"/v1/resources/{name}": "get",
		"/v1/topology/query":   "post",
		"/v1/incidents":        "get",
		"/v1/incidents/{id}":   "get",
		"/v1/rca/analyze":      "post",
		"/v1/events":           "get",
		"/v1/actions/{id}":     "get",
		"/v1/report":           "get",
	}
	if len(contract.Paths) != len(want) {
		t.Errorf("found %d endpoints, want %d", len(contract.Paths), len(want))
	}
	for path, method := range want {
		methods := contract.Paths[path]
		if len(methods) != 1 || methods[method].Responses["200"] == nil {
			t.Errorf("%s does not publish %s and its response", path, method)
		}
		operation := methods[method]
		public := path == "/v1/capabilities" || path == "/v1/openapi.json"
		if public && len(operation.Security) != 0 {
			t.Errorf("discovery endpoint %s requires a bearer token", path)
		}
		if !public && (len(operation.Security) != 1 || operation.Security[0]["kubernetesBearer"] == nil) {
			t.Errorf("data endpoint %s lacks bearer authentication", path)
		}
	}
}

func TestOpenAPISchemaPropertiesMatchDTOs(t *testing.T) {
	var contract struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]json.RawMessage `json:"properties"`
				Required   []string                   `json:"required"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(OpenAPI, &contract); err != nil {
		t.Fatalf("parse OpenAPI: %v", err)
	}
	dtos := map[string]any{
		"DeploymentPage": Page[Deployment]{}, "IncidentPage": Page[Incident]{}, "EventPage": Page[Event]{},
		"Ref": Ref{}, "Coverage": Coverage{}, "Deployment": Deployment{}, "Incident": Incident{},
		"Analysis": Analysis{}, "Candidate": Candidate{}, "Event": Event{}, "Action": Action{},
		"Report": Report{}, "MetricAssessment": MetricAssessment{}, "Finding": Finding{}, "Topology": Topology{}, "Edge": Edge{}, "Reference": Reference{},
		"TopologyRequest": TopologyRequest{}, "AnalysisRequest": AnalysisRequest{}, "Capabilities": Capabilities{},
		"Capability": Capability{}, "Error": Error{},
	}
	for name, dto := range dtos {
		schema := contract.Components.Schemas[name]
		kind := reflect.TypeOf(dto)
		if len(schema.Properties) != kind.NumField() {
			t.Errorf("%s declares %d fields, DTO has %d", name, len(schema.Properties), kind.NumField())
		}
		required := make(map[string]bool, len(schema.Required))
		for _, field := range schema.Required {
			required[field] = true
		}
		for i := 0; i < kind.NumField(); i++ {
			field := kind.Field(i)
			jsonName, options, _ := strings.Cut(field.Tag.Get("json"), ",")
			if schema.Properties[jsonName] == nil || required[jsonName] == strings.Contains(options, "omitempty") {
				t.Errorf("%s.%s does not match the DTO JSON tag", name, field.Name)
			}
		}
	}
}
