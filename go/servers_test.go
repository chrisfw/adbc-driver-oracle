package oracle

import (
	"strings"
	"testing"

	"github.com/sijms/go-ora/v2/configurations"
)

// The further addresses reach go-ora as its server parameter, in order after
// the URL's own host (anh trn 2026-12-07: node .67 refused, .69/.71 served).
func TestServersOption(t *testing.T) {
	db := &databaseImpl{}
	for k, v := range map[string]string{OptionServerHostname: "10.0.0.67", OptionPort: "1521", OptionServiceName: "svc.x",
		OptionUser: "u", OptionPassword: "p", OptionServers: "10.0.0.69:1521, 10.0.0.71:1521"} {
		if err := db.SetOption(k, v); err != nil {
			t.Fatal(err)
		}
	}
	dsn := db.buildDSN()
	cfg, err := configurations.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, s := range cfg.Servers {
		got = append(got, s.NetworkAddr())
	}
	if strings.Join(got, " ") != "10.0.0.67:1521 10.0.0.69:1521 10.0.0.71:1521" {
		t.Fatalf("servers %v from %s", got, strings.Replace(dsn, "u:p@", "u:***@", 1))
	}
	if err := db.SetOption(OptionServers, "10.0.0.69"); err == nil {
		t.Fatal("an address without a port must be refused")
	}
}
