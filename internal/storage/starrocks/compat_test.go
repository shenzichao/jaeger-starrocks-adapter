package starrocks

import (
	"strings"
	"testing"
)

func TestDDLNoTopologySpecificProperties(t *testing.T) {
	forbidden := []string{
		"replication_num",
		"storage_volume",
		"colocate_with",
		"storage_cooldown",
		"default_replication",
	}
	tables := []struct {
		name string
		ddl  string
	}{
		{"jaeger_spans", spansDDL},
		{"jaeger_trace_index", traceIndexDDL},
		{"jaeger_tags", jaegerTagsDDL},
		{"jaeger_service_ops", jaegerServiceOpsDDL},
		{"jaeger_dependencies_hourly", jaegerDepsDDL},
		{"schema_versions", schemaVersionsDDL},
	}
	for _, table := range tables {
		t.Run(table.name, func(t *testing.T) {
			lower := strings.ToLower(table.ddl)
			for _, kw := range forbidden {
				if strings.Contains(lower, kw) {
					t.Errorf("table %s DDL contains forbidden topology-specific property %q", table.name, kw)
				}
			}
		})
	}
}

func TestDDLHasPartitionAndDistribution(t *testing.T) {
	tables := []struct {
		name string
		ddl  string
	}{
		{"jaeger_spans", spansDDL},
		{"jaeger_trace_index", traceIndexDDL},
		{"jaeger_tags", jaegerTagsDDL},
		{"jaeger_service_ops", jaegerServiceOpsDDL},
		{"jaeger_dependencies_hourly", jaegerDepsDDL},
	}
	for _, table := range tables {
		t.Run(table.name, func(t *testing.T) {
			lower := strings.ToLower(table.ddl)
			if !strings.Contains(lower, "partition by") {
				t.Errorf("table %s DDL must have PARTITION BY", table.name)
			}
			if !strings.Contains(lower, "distributed by hash") {
				t.Errorf("table %s DDL must have DISTRIBUTED BY HASH", table.name)
			}
		})
	}
}
