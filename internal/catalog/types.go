package catalog

import (
	"fmt"
	"strings"
)

// OID represents PostgreSQL Object Identifiers for data types.
type OID uint32

const (
	OIDBool        OID = 16
	OIDBytea       OID = 17
	OIDInt8        OID = 20
	OIDInt2        OID = 21
	OIDInt4        OID = 23
	OIDText        OID = 25
	OIDJSON        OID = 114
	OIDFloat4      OID = 700
	OIDFloat8      OID = 701
	OIDUnknown     OID = 705
	OIDVarchar     OID = 1043
	OIDDate        OID = 1082
	OIDTimestamp   OID = 1114
	OIDTimestamptz OID = 1184
	OIDNumeric     OID = 1700
	OIDVoid        OID = 2278
	OIDUUID        OID = 2950
	OIDJSONB       OID = 3802
	OIDVector      OID = 16384 // Native AI Vector embedding type
)

// DataType represents the internal column data type.
type DataType int

const (
	TypeUnknown DataType = iota
	TypeBool
	TypeInt16
	TypeInt32
	TypeInt64
	TypeFloat32
	TypeFloat64
	TypeString
	TypeBytes
	TypeTimestamp
	TypeVector
	TypeJSON
	TypeUUID
	TypeNumeric
)

// String returns human readable type name.
func (d DataType) String() string {
	switch d {
	case TypeBool:
		return "BOOLEAN"
	case TypeInt16:
		return "SMALLINT"
	case TypeInt32:
		return "INTEGER"
	case TypeInt64:
		return "BIGINT"
	case TypeFloat32:
		return "REAL"
	case TypeFloat64:
		return "DOUBLE PRECISION"
	case TypeString:
		return "TEXT"
	case TypeBytes:
		return "BYTEA"
	case TypeTimestamp:
		return "TIMESTAMP"
	case TypeVector:
		return "VECTOR"
	case TypeJSON:
		return "JSONB"
	case TypeUUID:
		return "UUID"
	case TypeNumeric:
		return "NUMERIC"
	default:
		return "UNKNOWN"
	}
}

// OID returns the Postgres OID for this data type.
func (d DataType) OID() OID {
	switch d {
	case TypeBool:
		return OIDBool
	case TypeInt16:
		return OIDInt2
	case TypeInt32:
		return OIDInt4
	case TypeInt64:
		return OIDInt8
	case TypeFloat32:
		return OIDFloat4
	case TypeFloat64:
		return OIDFloat8
	case TypeString:
		return OIDText
	case TypeBytes:
		return OIDBytea
	case TypeTimestamp:
		return OIDTimestamp
	case TypeVector:
		return OIDVector
	case TypeJSON:
		return OIDJSONB
	case TypeUUID:
		return OIDUUID
	case TypeNumeric:
		return OIDNumeric
	default:
		return OIDText
	}
}

// TypeSize returns standard type byte size, or -1 for variable length.
func (d DataType) TypeSize() int16 {
	switch d {
	case TypeBool:
		return 1
	case TypeInt16:
		return 2
	case TypeInt32:
		return 4
	case TypeInt64:
		return 8
	case TypeFloat32:
		return 4
	case TypeFloat64:
		return 8
	case TypeTimestamp:
		return 8
	case TypeUUID:
		return 16
	default:
		return -1
	}
}

// IsSerialType returns true if the SQL type name requests auto-increment semantics.
func IsSerialType(sqlType string) bool {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	return upper == "SERIAL" || upper == "BIGSERIAL" || upper == "SMALLSERIAL"
}

// ParseDataType resolves a SQL string type name to internal DataType.
func ParseDataType(sqlType string) (DataType, error) {
	upper := strings.ToUpper(strings.Join(strings.Fields(sqlType), " "))
	// Strip parenthesized precision/length suffix for matching, e.g. VARCHAR(255), NUMERIC(10,2)
	base := upper
	if idx := strings.IndexByte(upper, '('); idx >= 0 {
		base = strings.TrimSpace(upper[:idx])
	}

	switch {
	case base == "VARCHAR" || base == "CHAR" || base == "CHARACTER" ||
		base == "CHARACTER VARYING" || base == "TEXT" || base == "STRING" || base == "BPCHAR" || base == "NAME":
		return TypeString, nil
	case base == "VECTOR" || upper == "FLOAT[]":
		return TypeVector, nil
	}

	switch base {
	case "BOOL", "BOOLEAN":
		return TypeBool, nil
	case "INT2", "SMALLINT", "SMALLSERIAL":
		return TypeInt16, nil
	case "INT", "INT4", "INTEGER", "SERIAL":
		return TypeInt32, nil
	case "INT8", "BIGINT", "BIGSERIAL":
		return TypeInt64, nil
	case "FLOAT4", "REAL", "FLOAT":
		return TypeFloat32, nil
	case "FLOAT8", "DOUBLE", "DOUBLE PRECISION":
		return TypeFloat64, nil
	case "NUMERIC", "DECIMAL":
		return TypeNumeric, nil
	case "BYTEA", "BLOB", "BYTES":
		return TypeBytes, nil
	case "TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE", "DATETIME", "DATE":
		return TypeTimestamp, nil
	case "JSON", "JSONB":
		return TypeJSON, nil
	case "UUID":
		return TypeUUID, nil
	default:
		return TypeUnknown, fmt.Errorf("unsupported SQL data type: %s", sqlType)
	}
}
