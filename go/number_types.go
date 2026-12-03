package oracle

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
)

var decimalTypeSpec = regexp.MustCompile(`^decimal\((\d{1,2}),\s*(-?\d{1,3})\)$`)

// parseNumberTypes reads OptionNumberTypes: a JSON object of column name to
// "int64", "float64", "string" or "decimal(P,S)" (P 1-38).
func parseNumberTypes(value string) (map[string]arrow.DataType, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var raw map[string]string
	if err := json.Unmarshal([]byte(value), &raw); err != nil {
		return nil, fmt.Errorf("not a JSON object of column to type: %v", err)
	}
	out := make(map[string]arrow.DataType, len(raw))
	for col, t := range raw {
		var dt arrow.DataType
		switch v := strings.ToLower(strings.TrimSpace(t)); v {
		case "int64":
			dt = arrow.PrimitiveTypes.Int64
		case "float64":
			dt = arrow.PrimitiveTypes.Float64
		case "string":
			dt = arrow.BinaryTypes.String
		default:
			m := decimalTypeSpec.FindStringSubmatch(v)
			if m == nil {
				return nil, fmt.Errorf("column %s: %q is not int64, float64, string or decimal(P,S)", col, t)
			}
			p, _ := strconv.Atoi(m[1])
			sc, _ := strconv.Atoi(m[2])
			if p < 1 || p > 38 || sc > p {
				return nil, fmt.Errorf("column %s: %q is out of range (P 1-38, S <= P)", col, t)
			}
			dt = &arrow.Decimal128Type{Precision: int32(p), Scale: int32(sc)}
		}
		out[strings.ToUpper(strings.TrimSpace(col))] = dt
	}
	return out, nil
}

// pinnedNumberTypes maps OptionNumberTypes onto a result's NUMBER columns by
// position (only NUMBER columns: a pin never changes another type).
func pinnedNumberTypes(colTypes []*sql.ColumnType, byName map[string]arrow.DataType) map[int]arrow.DataType {
	if len(byName) == 0 {
		return nil
	}
	out := map[int]arrow.DataType{}
	for i, ct := range colTypes {
		if strings.ToUpper(ct.DatabaseTypeName()) != "NUMBER" {
			continue
		}
		if dt, ok := byName[strings.ToUpper(ct.Name())]; ok {
			out[i] = dt
		}
	}
	return out
}
