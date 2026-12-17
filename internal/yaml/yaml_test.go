//go:build unit
// +build unit

// Copyright (C) 2026 ScyllaDB

package yaml_test

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/gocql/gocql/internal/yaml"
	"github.com/gocql/gocql/scyllacloud"
)

func TestCloudBundleJSONFields(t *testing.T) {
	var config scyllacloud.ConnectionConfig
	err := yaml.Unmarshal([]byte(`
currentContext: default
AUTHINFOS:
  default:
    username: 123
    password: "yes"
    clientCertificateData: Y2VydA==
    clientKeyData: a2V5
datacenters:
  dc1:
    server: example.com
    nodeDomain: example.com
    tlsServerName: proxy.example.com
    certificateAuthorityData: Y2E=
    insecureSkipTlsVerify: yes
contexts:
  default:
    authInfoName: default
    datacenterName: dc1
parameters:
  defaultConsistency: LOCAL_QUORUM
  defaultSerialConsistency: LOCAL_SERIAL
kind: 2026-12-15
futureField: ignored
`), &config)
	if err != nil {
		t.Fatal(err)
	}
	want := scyllacloud.ConnectionConfig{
		CurrentContext: "default",
		AuthInfos: map[string]*scyllacloud.AuthInfo{
			"default": {Username: "123", Password: "yes", ClientCertificateData: []byte("cert"), ClientKeyData: []byte("key")},
		},
		Datacenters: map[string]*scyllacloud.Datacenter{
			"dc1": {Server: "example.com", NodeDomain: "example.com", TLSServerName: "proxy.example.com", CertificateAuthorityData: []byte("ca"), InsecureSkipTLSVerify: true},
		},
		Contexts: map[string]*scyllacloud.Context{
			"default": {AuthInfoName: "default", DatacenterName: "dc1"},
		},
		Parameters: &scyllacloud.Parameters{
			DefaultConsistency: scyllacloud.DefaultLocalQuorumConsistency, DefaultSerialConsistency: scyllacloud.DefaultLocalSerialConsistency,
		},
		Kind: "2026-12-15",
	}
	if !reflect.DeepEqual(config, want) {
		t.Fatalf("decoded config = %#v, want %#v", config, want)
	}
	data, err := yaml.Marshal(&want)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "clientCertificateData: Y2VydA==") || !strings.Contains(string(data), "currentContext: default") {
		t.Fatalf("JSON names and base64 bytes must be preserved: %s", data)
	}
	var roundTrip scyllacloud.ConnectionConfig
	if err := yaml.Unmarshal(data, &roundTrip); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(roundTrip, want) {
		t.Fatalf("round trip = %#v, want %#v", roundTrip, want)
	}
}

func TestCloudBundleDecodeErrors(t *testing.T) {
	for _, input := range []string{
		"authInfos: [",
		"authInfos: {default: {clientKeyData: invalid-base64}}",
		"datacenters: {dc1: {insecureSkipTlsVerify: 'yes'}}",
		"contexts: [default]",
		"kind: !!timestamp invalid-date",
		"value: &loop {value: *loop}",
		"defaults: &loop {<<: *loop}",
		"authInfos: {default: {<<: 4}}",
		"authInfos:\n  ? default: x\n  : {password: p}\n  <<: {}",
		"authInfos:\n  <<:\n    ? default: x\n    : {password: p}",
		"{a: 1, b: 2, c: 3}: x\n<<: {d: 4}\n",
		"authInfos:\n  {}: x\n  <<: {default: {password: p}}",
		"authInfos:\n  default:\n    ? !!merge []\n    : ignored\n    <<: {password: secret}",
		"contexts: {9223372036854775808: {datacenterName: dc1}}",
		"authInfos: {<<: {default: {<<: {9223372036854775808: ignored}}}}",
	} {
		t.Run(input, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			if err := yaml.Unmarshal([]byte(input), &config); err == nil {
				t.Fatal("expected invalid bundle to fail")
			}
		})
	}
}

func TestCloudBundlePermissiveDecoding(t *testing.T) {
	var config scyllacloud.ConnectionConfig
	if err := yaml.Unmarshal([]byte("currentContext: first\ncurrentContext: last\n---\ninvalid: ["), &config); err != nil {
		t.Fatal(err)
	}
	if config.CurrentContext != "last" {
		t.Fatalf("currentContext = %q, want last", config.CurrentContext)
	}
	if err := yaml.Unmarshal(nil, &config); err != nil {
		t.Fatal(err)
	}
}

func TestCloudBundleNumericContextNames(t *testing.T) {
	for _, tc := range []struct{ value, key, want string }{
		{"1.23456789", "1.23456789", "1.2345679"},
		{`".inf"`, ".inf", ".inf"},
		{`"-.inf"`, "-.inf", "-.inf"},
		{`".nan"`, ".nan", ".nan"},
		{"-0", "-0", "0"},
		{"+0x12", "+0x12", "18"},
		{"yes", "yes", "true"},
		{`"1.23456789"`, `"1.23456789"`, "1.23456789"},
		{"&name 1.23456789", "*name", "1.2345679"},
		{"&name <<", "*name", "<<"},
		{"name", "!!merge name", "name"},
	} {
		for _, merged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/merged=%t", tc.key, merged), func(t *testing.T) {
				var config scyllacloud.ConnectionConfig
				mapping := fmt.Sprintf("{%s: {datacenterName: dc1}}", tc.key)
				if merged {
					mapping = "{<<: " + mapping + "}"
				}
				input := fmt.Sprintf("currentContext: %s\ncontexts: %s", tc.value, mapping)
				if err := yaml.Unmarshal([]byte(input), &config); err != nil {
					t.Fatal(err)
				}
				if config.CurrentContext != tc.want || config.Contexts[config.CurrentContext] == nil {
					t.Fatalf("current context %q must resolve to %q in %#v", config.CurrentContext, tc.want, config.Contexts)
				}
			})
		}
	}
}

func TestCloudBundleExplicitLegacyBooleans(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  bool
	}{
		{"yes", true}, {"YES", true}, {"on", true}, {"y", true},
		{"no", false}, {"NO", false}, {"off", false}, {"n", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			input := fmt.Sprintf("datacenters: {dc1: {insecureSkipTlsVerify: !!bool %s}}", tc.value)
			if err := yaml.Unmarshal([]byte(input), &config); err != nil {
				t.Fatal(err)
			}
			if config.Datacenters["dc1"].InsecureSkipTLSVerify != tc.want {
				t.Fatalf("explicit bool %s did not decode as %t", tc.value, tc.want)
			}
		})
	}
}

func TestCloudBundleScalarCredentials(t *testing.T) {
	for _, tc := range []struct{ value, want string }{
		{"-0", "0"}, {"!!int -0", "0"}, {"!!float -0", "0"}, {"-0.0", "-0"}, {`"-0"`, "-0"},
		{"!!str yes", "yes"}, {`"yes"`, "yes"},
		{"<<", "<<"}, {"!!merge <<", "<<"}, {"!!merge literal", "literal"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			input := fmt.Sprintf("authInfos: {default: {password: %s}}", tc.value)
			if err := yaml.Unmarshal([]byte(input), &config); err != nil {
				t.Fatal(err)
			}
			if got := config.AuthInfos["default"].Password; got != tc.want {
				t.Fatalf("password = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCloudBundleLargeIntegerCredentials(t *testing.T) {
	for _, tc := range []struct{ value, want string }{
		{"9223372036854775807", "9223372036854775807"},
		{"9223372036854775808", "9223372036854775808"},
		{"+9223372036854775808", "9.223372e+18"},
		{"+18446744073709551615", "1.8446744e+19"},
		{"+0x8000000000000000", "+0x8000000000000000"},
		{`"+9223372036854775808"`, "+9223372036854775808"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			input := fmt.Sprintf("authInfos: {default: {password: %s}}", tc.value)
			if err := yaml.Unmarshal([]byte(input), &config); err != nil {
				t.Fatal(err)
			}
			if got := config.AuthInfos["default"].Password; got != tc.want {
				t.Fatalf("password = %q, want %q", got, tc.want)
			}
		})
	}
	for _, value := range []string{"!!int +9223372036854775808", "!!float 9223372036854775808", "!!int +0x8000000000000000", "!!float +0x8000000000000000"} {
		t.Run(value, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			if err := yaml.Unmarshal([]byte(fmt.Sprintf("authInfos: {default: {password: %s}}", value)), &config); err == nil {
				t.Fatal("expected invalid numeric tag to fail")
			}
		})
	}
}

func TestCloudBundleMergeOrder(t *testing.T) {
	for _, tc := range []struct{ mapping, want string }{
		{"{password: explicit, <<: *defaults}", "inherited"},
		{"{password: explicit, ! <<: *defaults}", "inherited"},
		{"{password: explicit, ! '<<': *defaults}", "inherited"},
		{"{password: explicit, '<<': *defaults}", "explicit"},
		{"{<<: *defaults, password: explicit}", "explicit"},
		{"{password: explicit, <<: [*defaults, *other]}", "inherited"},
		{"{<<: [*defaults, *other], password: explicit}", "explicit"},
		{"{<<: *defaults, <<: *other}", "other"},
		{"{<<: {<<: *defaults, password: nested}}", "nested"},
		{"{<<: {<<: *defaults}}", "inherited"},
		{"{<<: {<<: {<<: *defaults}}}", "inherited"},
		{"{<<: [], password: explicit}", "explicit"},
		{"{password: explicit, <<: []}", "explicit"},
	} {
		t.Run(tc.mapping, func(t *testing.T) {
			input := "defaults: &defaults {password: inherited}\nother: &other {password: other}\nauthInfos: {default: " + tc.mapping + "}"
			var config scyllacloud.ConnectionConfig
			if err := yaml.Unmarshal([]byte(input), &config); err != nil {
				t.Fatal(err)
			}
			if got := config.AuthInfos["default"].Password; got != tc.want {
				t.Fatalf("password = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCloudBundleMergeReplacesValues(t *testing.T) {
	for _, mapping := range []string{
		"{<<: {default: {<<: {9223372036854775808: ignored}}}, default: {password: final}}",
		"{default: {<<: {9223372036854775808: ignored}}, <<: {default: {password: final}}}",
		"{<<: {<<: {default: {<<: {9223372036854775808: ignored}}}}, default: {password: final}}",
		"{<<: [{default: {password: final}}, {default: {<<: {9223372036854775808: ignored}}}]}",
	} {
		t.Run(mapping, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			if err := yaml.Unmarshal([]byte("authInfos: "+mapping), &config); err != nil {
				t.Fatal(err)
			}
			if got := config.AuthInfos["default"].Password; got != "final" {
				t.Fatalf("password = %q, want final", got)
			}
		})
	}
}

func TestCloudBundleMergedZeroKeys(t *testing.T) {
	for _, tc := range []struct {
		mapping string
		want    map[string]string
	}{
		{"{-0.0: {server: first}, <<: {0.0: {server: last}}}", map[string]string{"0": "last"}},
		{"{0.0: {server: first}, <<: {-0.0: {server: last}}}", map[string]string{"-0": "last"}},
		{"{<<: {-0.0: {server: first}}, 0.0: {server: last}}", map[string]string{"0": "last"}},
		{"{<<: {0.0: {server: first}}, -0.0: {server: last}}", map[string]string{"-0": "last"}},
		{"{<<: {<<: {-0.0: {server: first}}}, 0.0: {server: last}}", map[string]string{"0": "last"}},
		{"{<<: {<<: {0.0: {server: first}}}, -0.0: {server: last}}", map[string]string{"-0": "last"}},
		{"{-0.0: {server: only}}", map[string]string{"-0": "only"}},
		{"{-0: {server: integer}, -0.0: {server: float}}", map[string]string{"0": "integer", "-0": "float"}},
		{"{<<: {-0.0: {server: only}}}", map[string]string{"-0": "only"}},
		{"{0: {server: integer}, <<: {-0.0: {server: float}}}", map[string]string{"0": "integer", "-0": "float"}},
		{"{-0: {server: integer}, <<: {-0.0: {server: float}}}", map[string]string{"0": "integer", "-0": "float"}},
		{"{-0.0: {server: float}, <<: {-0: {server: integer}}}", map[string]string{"0": "integer", "-0": "float"}},
		{"{<<: {-0: {server: integer}}, -0.0: {server: float}}", map[string]string{"0": "integer", "-0": "float"}},
		{"{!!float -0: {server: first}, <<: {-0.0: {server: last}}}", map[string]string{"-0": "last"}},
	} {
		t.Run(tc.mapping, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			if err := yaml.Unmarshal([]byte("datacenters: "+tc.mapping), &config); err != nil {
				t.Fatal(err)
			}
			got := make(map[string]string, len(config.Datacenters))
			for name, dc := range config.Datacenters {
				got[name] = dc.Server
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("datacenters = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestCloudBundleMergeKeyAliases(t *testing.T) {
	for _, key := range []string{"&name <<", "! &name <<"} {
		t.Run(key, func(t *testing.T) {
			var config scyllacloud.ConnectionConfig
			input := fmt.Sprintf(`defaults: &defaults
  %s: {password: inherited}
currentContext: "<<"
contexts:
  ? *name
  : {datacenterName: dc1}
  <<: {}
authInfos:
  default: {password: *name}
  inherited: {<<: *defaults}
`, key)
			if err := yaml.Unmarshal([]byte(input), &config); err != nil {
				t.Fatal(err)
			}
			if config.CurrentContext != "<<" || config.Contexts["<<"] == nil || config.AuthInfos["default"].Password != "<<" {
				t.Fatalf("aliased merge scalar lost its string meaning: %#v", config)
			}
			if got := config.AuthInfos["inherited"].Password; got != "inherited" {
				t.Fatalf("merged password = %q, want inherited", got)
			}
		})
	}
}
